//! go-file: pkg/executor/infoschema_reader.go
//! go-file: pkg/planner/core/memtable_infoschema_extractor.go
//! go-file: pkg/executor/internal/pdhelper/pd.go
//!
//! Execution-time `INFORMATION_SCHEMA` retrievers (`MemTableRetriever`, `HugeMemTableRetriever`)
//! and asynchronous schema/table enumeration (`D12.13`, `specs/D12.13-infoschema-reader/spec.md`
//! §2.2 & §3.4).
//!
//! This module implements all 8 core `INFORMATION_SCHEMA` tables (`IS2` + `IS3` + `IS4`):
//! - `SCHEMATA`
//! - `TABLES`
//! - `COLUMNS`
//! - `STATISTICS`
//! - `PARTITIONS`
//! - `TIDB_INDEXES`
//! - `KEY_COLUMN_USAGE`
//! - `REFERENTIAL_CONSTRAINTS`

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::{Arc, LazyLock};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::blocked::blocked_by;
use tidb_base::contextutil::new_static_warn_handler;
use tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied;
use tidb_base::errno::{self, MySQLErrName};
use tidb_base::go_args;
use tidb_base::gostd::time::{self as gotime, Location};
use tidb_base::incompatible_metadata::is_incompatible_metadata;
use tidb_base::mysql;
use tidb_chunk::chunk::Chunk;
use tidb_expression::simple_rewriter::find_field_name_idx_by_col_name;
use tidb_infoschema::cluster::{
    ClusterTableMemoryUsage, ClusterTableMemoryUsageOpsHistory, ClusterTableProcesslist,
    ClusterTableTrxSummary, append_host_info_to_rows,
};
use tidb_infoschema::error::ErrTableNotExists;
use tidb_infoschema::infoschema::has_auto_increment_column;
use tidb_infoschema::infoschema_v2::{Ctx, with_refill_option};
use tidb_infoschema::memtables::{
    CatalogVal, DataLockWaitsColumnCurrentHoldingTrxID, DataLockWaitsColumnKey,
    DataLockWaitsColumnKeyInfo, DataLockWaitsColumnSQLDigest, DataLockWaitsColumnSQLDigestText,
    DataLockWaitsColumnTrxID, ForeignKeyType, PrimaryConstraint, PrimaryKeyType,
    TableAnalyzeStatus, TableAttributes, TableCharacterSets, TableCheckConstraints,
    TableClientErrorsSummaryByHost, TableClientErrorsSummaryByUser, TableClientErrorsSummaryGlobal,
    TableClusterInfo, TableCollationCharacterSetApplicability, TableCollations,
    TableColumnPrivileges, TableConstraints, TableEngines, TableKeyColumn, TableKeywords,
    TableMemoryUsage, TableMemoryUsageOpsHistory, TableMetricTables, TablePartitions,
    TablePlacementPolicies, TableProcesslist, TableProfiling, TableReferConst, TableResourceGroups,
    TableRunawayWatches, TableSchemaPrivileges, TableSchemata, TableSequences, TableSessionVar,
    TableStatistics, TableTablePrivileges, TableTables, TableTiDBCheckConstraints,
    TableTiDBHotRegions, TableTiDBIndexes, TableTiDBServersInfo, TableTiKVRegionStatus,
    TableTiKVStoreStatus, TableTrxSummary, TableUserAttributes, TableUserPrivileges,
    TableVariablesInfo, TableViews, UniqueKeyType, get_sharding_info,
};
use tidb_infoschema::metadef::ClusterTableInstanceColumnName;
use tidb_infoschema::metric_table_def::METRIC_TABLE_MAP;
use tidb_infoschema::table::column::{get_col_default_value, new_col_desc, to_column};
use tidb_infoschema::util::misc::is_system_view;
use tidb_memory::meminfo::get_mem_total_ignore_err;
use tidb_memory::memstats::read_mem_stats;
use tidb_memory::tracker::{
    GlobalDiskUsageTracker, MemoryLimitGCLast, MemoryLimitGCTotal, QueryForceDisk,
    ServerMemoryLimit, Tracker, TriggerMemoryLimitGC,
};
use tidb_model::{
    ColumnInfo, DefaultValueRef, StatePublic, TableCacheStatusEnable, TableInfo, TempTableLocal,
};
use tidb_parser::ParseOptions;
use tidb_parser::auth::{RoleIdentity, UserIdentity};
use tidb_parser::gocharset;
use tidb_parser::model::{
    CIStr, PartitionTypeKey, PartitionTypeList, PartitionTypeRange, ReferOptionType,
};
use tidb_parser::types::FieldType;
use tidb_planner::PlanCtx;
use tidb_planner::core::memtable_infoschema_extractor::{
    InfoSchemaBaseExtractor, InfoSchemaCheckConstraintsExtractor, InfoSchemaColumnsExtractor,
    InfoSchemaIndexesExtractor, InfoSchemaKeyColumnUsageExtractor, InfoSchemaPartitionsExtractor,
    InfoSchemaReferConstExtractor, InfoSchemaSchemataExtractor, InfoSchemaSequenceExtractor,
    InfoSchemaStatisticsExtractor, InfoSchemaTableConstraintsExtractor, InfoSchemaTablesExtractor,
    InfoSchemaTiDBCheckConstraintsExtractor, InfoSchemaViewsExtractor, parse_ids,
};
use tidb_planner::core::memtable_predicate_extractor::{
    MemTablePredicateExtractor, TableStorageStatsExtractor, TiFlashSystemTableExtractor,
    TiKVRegionStatusExtractor,
};
use tidb_planner::core::plan_cache_utils::{InfoSchemaLookup, statement_table_names};
use tidb_planner::core::planbuilder::{PlanBuilderOptNoExecution, new_plan_builder};
use tidb_planner::core::preprocess::InfoSchemaHandle;
use tidb_planner::hint::hint_query_block::new_qb_hint_handler;
use tidb_privilege::cache::priv_to_string;
use tidb_privilege::{PrivilegeManager, new_user_attr_filter};
use tidb_sessionctx::exprctx::{
    ExprContextRef, OptPropAdvisoryLock, OptPropDDLOwnerInfo, OptPropKVStore,
};
use tidb_sessionctx::expropt::{
    InfoSchemaPropProvider, InfoSchemaPropReader, PrivilegeChecker, PrivilegeCheckerProvider,
    PrivilegeCheckerRef,
};
use tidb_sessionctx::exprstatic as es;
use tidb_sessionctx::session_mgr::SessionManager;
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
use tidb_sessionctx::variable::{
    TypeEnum, TypeFloat, TypeInt, TypeUnsigned, get_sys_vars,
    global_system_variable_initial_value_for_store,
};
use tidb_statistics::handle::Handle as StatsHandle;
use tidb_statistics::handle::cache::StatsTableRowCache;
use tidb_types::binary_literal::BinaryLiteral;
use tidb_types::collate::get_supported_collations;
use tidb_types::datum::{
    Datum, estimated_mem_usage, new_bytes_datum, new_decimal_datum, new_int_datum,
    new_string_datum, new_time_datum, new_uint_datum,
};
use tidb_types::etc::{is_string, is_type_fractionable, is_type_numeric, type_to_str};
use tidb_types::field_name::FieldName;
use tidb_types::field_type::UnspecifiedLength;
use tidb_types::fsp::DefaultFsp;
use tidb_types::mydecimal::MyDecimal;
use tidb_types::time::{ZeroDatetimeStr, from_go_time, new_time};

use crate::exec::ExecCtx;
use crate::glue::{
    AnalyzeJobEntry, InfoSchemaRef, MemoryUsageOpsHistoryEntry, MemoryUsageSnapshot,
};

/// Empty fallback row-stats cache used when no `StatsHandle` is bound (unit/mock sessions),
/// preserving `IsSequence() => row_count = 1` parity.
static EMPTY_ROW_STATS_CACHE: LazyLock<StatsTableRowCache> = LazyLock::new(StatsTableRowCache::new);

/// Helper constructing a string [`Datum`] from any `&str` (deref-coercing `&String`).
// glue: Go types.NewStringDatum wrapper
#[inline]
fn str_datum(s: &str) -> Datum {
    new_string_datum(s)
}

/// `lowerPrimaryKeyName = strings.ToLower(mysql.PrimaryKeyName)`.
const LOWER_PRIMARY_KEY_NAME: &str = "primary";

/// Default batch size returned per `MemTableRetriever::retrieve` call (`infoschema_reader.go:256`).
const MAX_RETRIEVE_COUNT: usize = 1024;

/// `memtableRetriever` (`pkg/executor/infoschema_reader.go:94-108`).
pub(crate) struct MemTableRetriever {
    table: Arc<TableInfo>,
    columns: Vec<Arc<ColumnInfo>>,
    rows: Vec<Vec<Datum>>,
    row_idx: usize,
    retrieved: bool,
    initialized: bool,
    extractor: Option<Box<dyn MemTablePredicateExtractor>>,
    is: InfoSchemaRef,
    privilege_manager: Option<Arc<dyn PrivilegeManager>>,
    active_roles: Vec<RoleIdentity>,
    stats_handle: Option<Arc<StatsHandle>>,
    time_zone: Arc<Location>,
    mem_tracker: Option<Arc<Tracker>>,
    acc_mem_per_batch: i64,
    acc_mem_record_cnt: usize,
    profiling_enabled: bool,
    precomputed_rows: Option<Vec<Vec<Datum>>>,
    user: Option<UserIdentity>,
    session_manager: Option<Arc<dyn SessionManager>>,
    stmt_time_zone: Arc<Location>,
    memory_usage_snapshot: Option<MemoryUsageSnapshot>,
    memory_usage_ops_history: Option<Vec<MemoryUsageOpsHistoryEntry>>,
    store: Option<Arc<dyn tidb_kv::kv::Storage>>,
    domain_is: Option<InfoSchemaRef>,
    cluster_topo: Option<crate::cluster_info::ClusterTopologyInput>,
    analyze_jobs: Option<Vec<AnalyzeJobEntry>>,
    instance_addr: Option<String>,
}

impl MemTableRetriever {
    /// Constructs a new `MemTableRetriever` with session state captured at build time (N2).
    // glue: Go composite literal &memtableRetriever{...}
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        table: Arc<TableInfo>,
        columns: Vec<Arc<ColumnInfo>>,
        extractor: Option<Box<dyn MemTablePredicateExtractor>>,
        is: InfoSchemaRef,
        privilege_manager: Option<Arc<dyn PrivilegeManager>>,
        active_roles: Vec<RoleIdentity>,
        stats_handle: Option<Arc<StatsHandle>>,
        time_zone: Arc<Location>,
        mem_tracker: Option<Arc<Tracker>>,
        profiling_enabled: bool,
        precomputed_rows: Option<Vec<Vec<Datum>>>,
    ) -> Self {
        let stmt_time_zone = Arc::clone(&time_zone);
        Self {
            table,
            columns,
            rows: Vec::new(),
            row_idx: 0,
            retrieved: false,
            initialized: false,
            extractor,
            is,
            privilege_manager,
            active_roles,
            stats_handle,
            time_zone,
            mem_tracker,
            acc_mem_per_batch: 0,
            acc_mem_record_cnt: 0,
            profiling_enabled,
            precomputed_rows,
            user: None,
            session_manager: None,
            stmt_time_zone,
            memory_usage_snapshot: None,
            memory_usage_ops_history: None,
            store: None,
            domain_is: None,
            cluster_topo: None,
            analyze_jobs: None,
            instance_addr: None,
        }
    }

    /// Attaches the KV storage and domain InfoSchema captured in `build_mem_table` (`D12.13 CSD2a`, N2).
    // glue: builder setter for Storage and DomainInfoSchema
    pub(crate) fn with_storage(
        mut self,
        store: Option<Arc<dyn tidb_kv::kv::Storage>>,
        domain_is: Option<InfoSchemaRef>,
    ) -> Self {
        self.store = store;
        self.domain_is = domain_is;
        self
    }

    /// Attaches storage and pre-fetched etcd cluster topology captured in `build_mem_table` (`D12.13 CSD6`, N2).
    // glue: builder setter for Storage + ClusterTopologyInput
    pub(crate) fn with_cluster_context(
        mut self,
        store: Option<Arc<dyn tidb_kv::kv::Storage>>,
        cluster_topo: Option<crate::cluster_info::ClusterTopologyInput>,
    ) -> Self {
        self.store = store;
        self.cluster_topo = cluster_topo;
        self
    }

    /// Attaches analyze jobs scanned from `mysql.analyze_jobs` in `build_mem_table` (`D12.13 CSD3`, N2).
    // glue: builder setter for AnalyzeJobEntry rows
    pub(crate) fn with_analyze_jobs(mut self, analyze_jobs: Option<Vec<AnalyzeJobEntry>>) -> Self {
        self.analyze_jobs = analyze_jobs;
        self
    }

    /// Attaches the session user identity captured in `build_mem_table` (N2).
    // glue: builder setter for SessionVars.User
    pub(crate) fn with_user(mut self, user: Option<UserIdentity>) -> Self {
        self.user = user;
        self
    }

    /// Attaches the local `IP:StatusPort` instance address for `CLUSTER_*` tables (`D12.13 CSD8c`).
    // glue: builder setter for infoschema.GetInstanceAddr
    pub(crate) fn with_instance_addr(mut self, instance_addr: Option<String>) -> Self {
        self.instance_addr = instance_addr;
        self
    }

    /// Attaches node-local runtime diagnostic handles captured in `build_mem_table` (`D12.13 RL1`, N2).
    // glue: builder setter for SessionManager, StmtCtx.TimeZone, and servermemorylimit snapshots
    pub(crate) fn with_runtime_local(
        mut self,
        session_manager: Option<Arc<dyn SessionManager>>,
        stmt_time_zone: Arc<Location>,
        memory_usage_snapshot: Option<MemoryUsageSnapshot>,
        memory_usage_ops_history: Option<Vec<MemoryUsageOpsHistoryEntry>>,
    ) -> Self {
        self.session_manager = session_manager;
        self.stmt_time_zone = stmt_time_zone;
        self.memory_usage_snapshot = memory_usage_snapshot;
        self.memory_usage_ops_history = memory_usage_ops_history;
        self
    }

    /// `memtableRetriever.recordMemoryConsume` (`infoschema_reader.go:270-282`).
    // go: memtableRetriever.recordMemoryConsume L1
    fn record_memory_consume(&mut self, data: &[Datum]) -> Result<(), Error> {
        let Some(tracker) = &self.mem_tracker else {
            return Ok(());
        };
        let size = estimated_mem_usage(data, 1);
        self.acc_mem_per_batch += size;
        self.acc_mem_record_cnt += 1;
        if self.acc_mem_record_cnt >= 1024 {
            tracker.consume(self.acc_mem_per_batch)?;
            self.acc_mem_per_batch = 0;
            self.acc_mem_record_cnt = 0;
        }
        Ok(())
    }

    /// Returns the process-wide `StatsTableRowCache` from `stats_handle`, or an empty fallback
    /// cache in unit/mock sessions without a `StatsHandle`.
    // glue: accessor for process-wide cache.TableRowStatsCache
    fn row_stats_cache(&self) -> &StatsTableRowCache {
        self.stats_handle
            .as_deref()
            .map(|h| h.table_row_stats_cache().as_ref())
            .unwrap_or(&EMPTY_ROW_STATS_CACHE)
    }

    /// Checks whether the caller holds `priv_` on `(db_l, tbl_l)`. When no privilege manager is
    /// installed (internal/mock sessions), access is permitted (Go `checker == nil`).
    // glue: Go checker == nil || checker.RequestVerification(...)
    fn has_priv(&self, db_l: &str, tbl_l: &str, priv_: mysql::PrivilegeType) -> bool {
        match &self.privilege_manager {
            None => true,
            Some(checker) => {
                checker.request_verification(&self.active_roles, db_l, tbl_l, "", priv_)
            }
        }
    }

    /// `memtableRetriever.retrieve` (`infoschema_reader.go:111-268`).
    // glue: convenience wrapper for tests without StatementContext
    #[cfg(test)]
    pub(crate) async fn retrieve(&mut self) -> Result<Vec<Vec<Datum>>, Error> {
        self.retrieve_with_stmt(None).await
    }

    /// `memtableRetriever.retrieve` (`infoschema_reader.go:111-268`).
    // go: memtableRetriever.retrieve L2 (InfoSchema, stats handle, time zone, profiling, variables_info, cluster topology, and privilege context are captured in build_mem_table, N2; IS2+IS3+SM1+CSD1+CSD6 tables dispatched here)
    pub(crate) async fn retrieve_with_stmt(
        &mut self,
        stmt_ctx: Option<&tidb_sessionctx::stmtctx::StatementContext>,
    ) -> Result<Vec<Vec<Datum>>, Error> {
        if self.retrieved {
            return Ok(Vec::new());
        }
        if !self.initialized {
            match self.table.name.o.as_str() {
                TableClusterInfo => {
                    if !self.has_priv("", "", mysql::ProcessPriv) {
                        return Err(
                            ErrSpecificAccessDenied.gen_with_stack_by_args(go_args!["PROCESS"])
                        );
                    }
                    self.data_for_tidb_cluster_info(stmt_ctx).await?;
                }
                TableSchemata => self.set_data_from_schemata()?,
                TableStatistics => self.set_data_for_statistics().await?,
                TableTables => self.set_data_from_tables().await?,
                TableReferConst => self.set_data_from_refer_const().await?,
                TablePartitions => self.set_data_from_partitions().await?,
                TableTiDBIndexes => self.set_data_from_indexes().await?,
                TableKeyColumn => self.set_data_from_key_column_usage().await?,
                TableEngines => self.set_data_from_engines()?,
                TableCharacterSets => self.set_data_from_character_sets()?,
                TableCollations => self.set_data_from_collations()?,
                TableCollationCharacterSetApplicability => {
                    self.data_for_collation_character_set_applicability()?
                }
                TableProfiling => self.set_data_for_pseudo_profiling()?,
                TableVariablesInfo => self.set_data_for_variables_info()?,
                TableSessionVar => {
                    self.rows = self.precomputed_rows.take().unwrap_or_default();
                }
                TableKeywords => self.set_data_from_keywords()?,
                TableViews => self.set_data_from_views().await?,
                TableSequences => self.set_data_from_sequences().await?,
                TableConstraints => self.set_data_from_table_constraints().await?,
                TableCheckConstraints => self.set_data_from_check_constraints().await?,
                TableTiDBCheckConstraints => self.set_data_from_tidb_check_constraints().await?,
                TablePlacementPolicies => self.set_data_from_placement_policies()?,
                TableUserPrivileges => self.set_data_from_user_privileges(),
                TableSchemaPrivileges => self.set_data_from_schema_privileges()?,
                TableTablePrivileges => self.set_data_from_table_privileges()?,
                TableColumnPrivileges => self.set_data_from_column_privileges()?,
                TableUserAttributes => self.set_data_for_user_attributes()?,
                TableProcesslist => self.set_data_for_process_list()?,
                ClusterTableProcesslist => self.set_data_for_cluster_process_list()?,
                TableTrxSummary => self.set_data_for_trx_summary()?,
                ClusterTableTrxSummary => self.set_data_for_cluster_trx_summary()?,
                TableMemoryUsage => self.set_data_for_memory_usage()?,
                ClusterTableMemoryUsage => self.set_data_for_cluster_memory_usage()?,
                TableMemoryUsageOpsHistory => self.set_data_for_memory_usage_ops_history()?,
                ClusterTableMemoryUsageOpsHistory => {
                    self.set_data_for_cluster_memory_usage_ops_history()?
                }
                TableClientErrorsSummaryGlobal
                | TableClientErrorsSummaryByUser
                | TableClientErrorsSummaryByHost => {
                    let tbl_name = self.table.name.o.clone();
                    self.set_data_for_client_errors_summary(&tbl_name)?;
                }
                TableRunawayWatches => self.set_data_from_runaway_watches()?,
                TableMetricTables => self.set_data_for_metric_tables()?,
                TableTiDBServersInfo => self.set_data_for_servers_info()?,
                TableTiKVStoreStatus => self.data_for_tikv_store_status().await?,
                TableTiKVRegionStatus => self.set_data_for_tikv_region_status().await?,
                TableAnalyzeStatus => self.set_data_for_analyze_status().await?,
                TableAttributes => self.set_data_for_attributes().await?,
                TableResourceGroups => self.set_data_from_resource_groups().await?,
                TableTiDBHotRegions => self.set_data_for_tidb_hot_regions().await?,
                other => {
                    return Err(tidb_base::errors::new(format!(
                        "unsupported information_schema table retriever: {other}"
                    )));
                }
            }
            if let Some(tracker) = &self.mem_tracker
                && self.acc_mem_per_batch > 0
            {
                tracker.consume(self.acc_mem_per_batch)?;
                self.acc_mem_per_batch = 0;
                self.acc_mem_record_cnt = 0;
            }
            self.initialized = true;
        }

        let remaining = self.rows.len().saturating_sub(self.row_idx);
        let ret_count = if remaining <= MAX_RETRIEVE_COUNT {
            self.retrieved = true;
            remaining
        } else {
            MAX_RETRIEVE_COUNT
        };
        let slice = &self.rows[self.row_idx..self.row_idx + ret_count];
        self.row_idx += ret_count;
        Ok(adjust_columns(slice, &self.columns, &self.table))
    }

    /// `memtableRetriever.setDataForVariablesInfo` (`infoschema_reader.go:329-372`).
    ///
    /// Rows are materialized in [`crate::memtable_reader::build_mem_table`] via
    /// [`build_variables_info_rows`] because `GetSessionOrGlobalSystemVar` requires
    /// `&mut SessionVars` (N2). Rust outputs variables in deterministic `REGISTRY.vars`
    /// registration order rather than Go's random map iteration order (`[M-MAPORDER]`).
    // go: memtableRetriever.setDataForVariablesInfo L2 (rows materialized in build_mem_table because GetSessionOrGlobalSystemVar needs &mut SessionVars, N2; deterministic REGISTRY order, M-MAPORDER)
    fn set_data_for_variables_info(&mut self) -> Result<(), Error> {
        let rows = self.precomputed_rows.take().unwrap_or_default();
        for row in &rows {
            self.record_memory_consume(row)?;
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataForUserAttributes` (`infoschema_reader.go:374-416`).
    ///
    /// Raw `mysql.user` rows are loaded at a fresh TSO snapshot via `Domain::fetch_user_attributes`
    /// and filtered with `UserAttrFilter` in [`crate::memtable_reader::build_mem_table`] (N2),
    /// replacing Go's internal `ExecRestrictedSQL`.
    // go: memtableRetriever.setDataForUserAttributes L2 (fresh KV snapshot scan via Domain::fetch_user_attributes in build_mem_table replaces ExecRestrictedSQL, N2)
    fn set_data_for_user_attributes(&mut self) -> Result<(), Error> {
        let rows = self.precomputed_rows.take().unwrap_or_default();
        for row in &rows {
            self.record_memory_consume(row)?;
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataFromSchemata` (`infoschema_reader.go:418-463`).
    // go: memtableRetriever.setDataFromSchemata L1
    fn set_data_from_schemata(&mut self) -> Result<(), Error> {
        let ex = self
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<InfoSchemaSchemataExtractor>())
            .ok_or_else(|| {
                tidb_base::errors::new("wrong extractor type, expected InfoSchemaSchemataExtractor")
            })?;
        if ex.base.skip_request {
            return Ok(());
        }
        let schemas = list_schemas(&ex.base, &self.is);
        let mut rows = Vec::with_capacity(schemas.len());
        for schema_name in schemas {
            let Some(schema) = self.is.schema_by_name(&schema_name) else {
                continue;
            };
            let charset = if !schema.charset.is_empty() {
                schema.charset.as_str()
            } else {
                mysql::DefaultCharset
            };
            let collation = if !schema.collate.is_empty() {
                schema.collate.as_str()
            } else {
                mysql::DefaultCollationName
            };
            let policy_name = match &schema.placement_policy_ref {
                Some(p) => str_datum(&p.name.o),
                None => Datum::default(),
            };
            if !self.has_priv(&schema.name.l, "", mysql::AllPrivMask) {
                continue;
            }
            rows.push(vec![
                str_datum(CatalogVal),     // CATALOG_NAME
                str_datum(&schema.name.o), // SCHEMA_NAME
                str_datum(charset),        // DEFAULT_CHARACTER_SET_NAME
                str_datum(collation),      // DEFAULT_COLLATION_NAME
                Datum::default(),          // SQL_PATH
                policy_name,               // TIDB_PLACEMENT_POLICY_NAME
            ]);
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataForStatistics` (`infoschema_reader.go:465-486`).
    // go: memtableRetriever.setDataForStatistics L1
    async fn set_data_for_statistics(&mut self) -> Result<(), Error> {
        let ex = self
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<InfoSchemaStatisticsExtractor>())
            .ok_or_else(|| {
                tidb_base::errors::new(
                    "wrong extractor type, expected InfoSchemaStatisticsExtractor",
                )
            })?
            .clone();
        if ex.base.skip_request {
            return Ok(());
        }
        let (schemas, tables) = list_schemas_and_tables(&ex.base, &self.is).await?;
        for (schema, table) in schemas.into_iter().zip(tables) {
            if !self.has_priv(&schema.l, &table.name.l, mysql::AllPrivMask) {
                continue;
            }
            self.set_data_for_statistics_in_table(&schema, &table, &ex);
        }
        Ok(())
    }

    /// `memtableRetriever.setDataForStatisticsInTable` (`infoschema_reader.go:488-585`).
    // go: memtableRetriever.setDataForStatisticsInTable L1
    fn set_data_for_statistics_in_table(
        &mut self,
        schema: &CIStr,
        table: &TableInfo,
        ex: &InfoSchemaStatisticsExtractor,
    ) {
        let cols = table.columns.as_deref().unwrap_or(&[]);
        let mut rows = Vec::new();
        if table.pk_is_handle && ex.has_primary_key() {
            for col in cols {
                if mysql::has_pri_key_flag(col.get_flag()) {
                    rows.push(vec![
                        str_datum(CatalogVal),    // TABLE_CATALOG
                        str_datum(&schema.o),     // TABLE_SCHEMA
                        str_datum(&table.name.o), // TABLE_NAME
                        str_datum("0"),           // NON_UNIQUE
                        str_datum(&schema.o),     // INDEX_SCHEMA
                        str_datum("PRIMARY"),     // INDEX_NAME
                        new_int_datum(1),         // SEQ_IN_INDEX
                        str_datum(&col.name.o),   // COLUMN_NAME
                        str_datum("A"),           // COLLATION
                        new_int_datum(0),         // CARDINALITY
                        Datum::default(),         // SUB_PART
                        Datum::default(),         // PACKED
                        str_datum(""),            // NULLABLE
                        str_datum("BTREE"),       // INDEX_TYPE
                        str_datum(""),            // COMMENT
                        str_datum(""),            // INDEX_COMMENT
                        str_datum("YES"),         // IS_VISIBLE
                        Datum::default(),         // Expression
                    ]);
                }
            }
        }
        let mut name_to_col: HashMap<&str, &ColumnInfo> = HashMap::with_capacity(cols.len());
        for c in cols {
            name_to_col.insert(c.name.l.as_str(), c.as_ref());
        }
        for index in table.indices.iter().flatten() {
            if !ex.has_index(&index.name.l) || index.state != StatePublic {
                continue;
            }
            let non_unique = if index.unique { "0" } else { "1" };
            for (i, key) in index.columns.iter().flatten().enumerate() {
                let Some(col) = name_to_col.get(key.name.l.as_str()).copied() else {
                    continue;
                };
                let nullable = if mysql::has_not_null_flag(col.get_flag()) {
                    ""
                } else {
                    "YES"
                };
                let visible = if index.invisible { "NO" } else { "YES" };
                let tbl_col = cols
                    .get(col.offset as usize)
                    .map(Arc::as_ref)
                    .unwrap_or(col);
                let (col_name, expression) = if tbl_col.hidden {
                    ("NULL", str_datum(&tbl_col.generated_expr_string))
                } else {
                    (col.name.o.as_str(), Datum::default())
                };
                let sub_part = if key.length != UnspecifiedLength {
                    new_int_datum(key.length as i64)
                } else {
                    Datum::default()
                };
                rows.push(vec![
                    str_datum(CatalogVal),         // TABLE_CATALOG
                    str_datum(&schema.o),          // TABLE_SCHEMA
                    str_datum(&table.name.o),      // TABLE_NAME
                    str_datum(non_unique),         // NON_UNIQUE
                    str_datum(&schema.o),          // INDEX_SCHEMA
                    str_datum(&index.name.o),      // INDEX_NAME
                    new_int_datum((i + 1) as i64), // SEQ_IN_INDEX
                    str_datum(col_name),           // COLUMN_NAME
                    str_datum("A"),                // COLLATION
                    new_int_datum(0),              // CARDINALITY
                    sub_part,                      // SUB_PART
                    Datum::default(),              // PACKED
                    str_datum(nullable),           // NULLABLE
                    str_datum("BTREE"),            // INDEX_TYPE
                    str_datum(""),                 // COMMENT
                    str_datum(&index.comment),     // INDEX_COMMENT
                    str_datum(visible),            // IS_VISIBLE
                    expression,                    // Expression
                ]);
            }
        }
        self.rows.extend(rows);
    }

    /// `memtableRetriever.setDataFromReferConst` (`infoschema_reader.go:587-639`).
    // go: memtableRetriever.setDataFromReferConst L1
    async fn set_data_from_refer_const(&mut self) -> Result<(), Error> {
        let ex = self
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<InfoSchemaReferConstExtractor>())
            .ok_or_else(|| {
                tidb_base::errors::new(
                    "wrong extractor type, expected InfoSchemaReferConstExtractor",
                )
            })?
            .clone();
        if ex.base.skip_request {
            return Ok(());
        }
        let (schemas, tables) = list_schemas_and_tables(&ex.base, &self.is).await?;
        let mut rows = Vec::new();
        for (schema, table) in schemas.into_iter().zip(tables) {
            if !table.is_base_table() {
                continue;
            }
            if !self.has_priv(&schema.l, &table.name.l, mysql::AllPrivMask) {
                continue;
            }
            for fk in table.foreign_keys.iter().flatten() {
                if !ex.has_constraint(&fk.name.l) {
                    continue;
                }
                let update_rule = if fk.on_update != 0 {
                    ReferOptionType(fk.on_update).to_string()
                } else {
                    "NO ACTION"
                };
                let delete_rule = if fk.on_delete != 0 {
                    ReferOptionType(fk.on_delete).to_string()
                } else {
                    "NO ACTION"
                };
                rows.push(vec![
                    str_datum(CatalogVal),      // CONSTRAINT_CATALOG
                    str_datum(&schema.o),       // CONSTRAINT_SCHEMA
                    str_datum(&fk.name.o),      // CONSTRAINT_NAME
                    str_datum(CatalogVal),      // UNIQUE_CONSTRAINT_CATALOG
                    str_datum(&schema.o),       // UNIQUE_CONSTRAINT_SCHEMA
                    str_datum("PRIMARY"),       // UNIQUE_CONSTRAINT_NAME
                    str_datum("NONE"),          // MATCH_OPTION
                    str_datum(update_rule),     // UPDATE_RULE
                    str_datum(delete_rule),     // DELETE_RULE
                    str_datum(&table.name.o),   // TABLE_NAME
                    str_datum(&fk.ref_table.o), // REFERENCED_TABLE_NAME
                ]);
            }
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataFromIndexes` (`infoschema_reader.go:1450-1473`).
    // go: memtableRetriever.setDataFromIndexes L1
    async fn set_data_from_indexes(&mut self) -> Result<(), Error> {
        let ex = self
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<InfoSchemaIndexesExtractor>())
            .ok_or_else(|| {
                tidb_base::errors::new("wrong extractor type, expected InfoSchemaIndexesExtractor")
            })?
            .clone();
        if ex.base.skip_request {
            return Ok(());
        }
        let (schemas, tables) = list_schemas_and_tables(&ex.base, &self.is).await?;
        let mut rows = Vec::new();
        for (schema, table) in schemas.into_iter().zip(tables) {
            self.set_data_from_index(&schema, &table, &mut rows);
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataFromIndex` (`infoschema_reader.go:1475-1569`).
    // go: memtableRetriever.setDataFromIndex L1
    fn set_data_from_index(&self, schema: &CIStr, tb: &TableInfo, rows: &mut Vec<Vec<Datum>>) {
        if !self.has_priv(&schema.l, &tb.name.l, mysql::AllPrivMask) {
            return;
        }
        let cols = tb.columns.as_deref().unwrap_or(&[]);
        if tb.pk_is_handle
            && let Some(pk_col) = cols.iter().find(|c| mysql::has_pri_key_flag(c.get_flag()))
        {
            rows.push(vec![
                str_datum(&schema.o),      // TABLE_SCHEMA
                str_datum(&tb.name.o),     // TABLE_NAME
                new_int_datum(0),          // NON_UNIQUE
                str_datum("PRIMARY"),      // KEY_NAME
                new_int_datum(1),          // SEQ_IN_INDEX
                str_datum(&pk_col.name.o), // COLUMN_NAME
                Datum::default(),          // SUB_PART
                str_datum(""),             // INDEX_COMMENT
                Datum::default(),          // Expression
                new_int_datum(0),          // INDEX_ID
                str_datum("YES"),          // IS_VISIBLE
                str_datum("YES"),          // CLUSTERED
                new_int_datum(0),          // IS_GLOBAL
                Datum::default(),          // PREDICATE
            ]);
        }
        for idx_info in tb.indices.iter().flatten() {
            if idx_info.state != StatePublic {
                continue;
            }
            let is_clustered = if tb.is_common_handle && idx_info.primary {
                "YES"
            } else {
                "NO"
            };
            let non_uniq = if idx_info.unique { 0 } else { 1 };
            let visible = if idx_info.invisible { "NO" } else { "YES" };
            let predicate = if !idx_info.condition_expr_string.is_empty() {
                str_datum(&idx_info.condition_expr_string)
            } else {
                Datum::default()
            };
            for (i, col) in idx_info.columns.iter().flatten().enumerate() {
                let sub_part = if col.length != UnspecifiedLength {
                    new_int_datum(col.length as i64)
                } else {
                    Datum::default()
                };
                let (col_name, expression) = match cols.get(col.offset as usize) {
                    Some(tbl_col) if tbl_col.hidden => {
                        ("NULL", str_datum(&tbl_col.generated_expr_string))
                    }
                    _ => (col.name.o.as_str(), Datum::default()),
                };
                rows.push(vec![
                    str_datum(&schema.o),                      // TABLE_SCHEMA
                    str_datum(&tb.name.o),                     // TABLE_NAME
                    new_int_datum(non_uniq),                   // NON_UNIQUE
                    str_datum(&idx_info.name.o),               // KEY_NAME
                    new_int_datum((i + 1) as i64),             // SEQ_IN_INDEX
                    str_datum(col_name),                       // COLUMN_NAME
                    sub_part,                                  // SUB_PART
                    str_datum(&idx_info.comment),              // INDEX_COMMENT
                    expression,                                // Expression
                    new_int_datum(idx_info.id),                // INDEX_ID
                    str_datum(visible),                        // IS_VISIBLE
                    str_datum(is_clustered),                   // CLUSTERED
                    new_int_datum(i64::from(idx_info.global)), // IS_GLOBAL
                    predicate.clone(),                         // PREDICATE
                ]);
            }
        }
    }

    /// `memtableRetriever.setDataFromKeyColumnUsage` (`infoschema_reader.go:1859-1886`).
    // go: memtableRetriever.setDataFromKeyColumnUsage L1
    async fn set_data_from_key_column_usage(&mut self) -> Result<(), Error> {
        let ex = self
            .extractor
            .as_deref()
            .and_then(|e| {
                e.as_any()
                    .downcast_ref::<InfoSchemaKeyColumnUsageExtractor>()
            })
            .ok_or_else(|| {
                tidb_base::errors::new(
                    "wrong extractor type, expected InfoSchemaKeyColumnUsageExtractor",
                )
            })?
            .clone();
        if ex.base.skip_request {
            return Ok(());
        }
        let (schemas, tables) = list_schemas_and_tables(&ex.base, &self.is).await?;
        let mut rows = Vec::with_capacity(tables.len());
        for (schema, table) in schemas.into_iter().zip(tables) {
            if !self.has_priv(&schema.l, &table.name.l, mysql::AllPrivMask) {
                continue;
            }
            if !ex.has_constraint_schema(&schema.l) {
                continue;
            }
            rows.extend(self.key_column_usage_in_table(&schema, &table, &ex));
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.keyColumnUsageInTable` (`infoschema_reader.go:1952-2052`).
    // go: memtableRetriever.keyColumnUsageInTable L1
    fn key_column_usage_in_table(
        &self,
        schema: &CIStr,
        table: &TableInfo,
        ex: &InfoSchemaKeyColumnUsageExtractor,
    ) -> Vec<Vec<Datum>> {
        let cols = table.columns.as_deref().unwrap_or(&[]);
        let mut rows = Vec::new();
        if table.pk_is_handle && ex.has_primary_key() {
            for col in cols {
                if mysql::has_pri_key_flag(col.get_flag()) {
                    rows.push(vec![
                        str_datum(CatalogVal),        // CONSTRAINT_CATALOG
                        str_datum(&schema.o),         // CONSTRAINT_SCHEMA
                        str_datum(PrimaryConstraint), // CONSTRAINT_NAME
                        str_datum(CatalogVal),        // TABLE_CATALOG
                        str_datum(&schema.o),         // TABLE_SCHEMA
                        str_datum(&table.name.o),     // TABLE_NAME
                        str_datum(&col.name.o),       // COLUMN_NAME
                        new_int_datum(1),             // ORDINAL_POSITION
                        new_int_datum(1),             // POSITION_IN_UNIQUE_CONSTRAINT
                        Datum::default(),             // REFERENCED_TABLE_SCHEMA
                        Datum::default(),             // REFERENCED_TABLE_NAME
                        Datum::default(),             // REFERENCED_COLUMN_NAME
                    ]);
                    break;
                }
            }
        }
        let mut name_to_col: HashMap<&str, &ColumnInfo> = HashMap::with_capacity(cols.len());
        for c in cols {
            name_to_col.insert(c.name.l.as_str(), c.as_ref());
        }
        for index in table.indices.iter().flatten() {
            let (idx_name, filter_idx_name) = if index.primary {
                (mysql::PrimaryKeyName, LOWER_PRIMARY_KEY_NAME)
            } else if index.unique {
                (index.name.o.as_str(), index.name.l.as_str())
            } else {
                // Only handle unique/primary key.
                continue;
            };
            if !ex.has_constraint(filter_idx_name) {
                continue;
            }
            for (i, key) in index.columns.iter().flatten().enumerate() {
                let Some(col) = name_to_col.get(key.name.l.as_str()).copied() else {
                    continue;
                };
                if col.hidden {
                    continue;
                }
                rows.push(vec![
                    str_datum(CatalogVal),         // CONSTRAINT_CATALOG
                    str_datum(&schema.o),          // CONSTRAINT_SCHEMA
                    str_datum(idx_name),           // CONSTRAINT_NAME
                    str_datum(CatalogVal),         // TABLE_CATALOG
                    str_datum(&schema.o),          // TABLE_SCHEMA
                    str_datum(&table.name.o),      // TABLE_NAME
                    str_datum(&col.name.o),        // COLUMN_NAME
                    new_int_datum((i + 1) as i64), // ORDINAL_POSITION
                    Datum::default(),              // POSITION_IN_UNIQUE_CONSTRAINT
                    Datum::default(),              // REFERENCED_TABLE_SCHEMA
                    Datum::default(),              // REFERENCED_TABLE_NAME
                    Datum::default(),              // REFERENCED_COLUMN_NAME
                ]);
            }
        }
        for fk in table.foreign_keys.iter().flatten() {
            if !ex.has_constraint(&fk.name.l) {
                continue;
            }
            let ref_cols = fk.ref_cols.as_deref().unwrap_or(&[]);
            for (i, key) in fk.cols.iter().flatten().enumerate() {
                let fk_ref_col = ref_cols.get(i).map(|c| c.o.as_str()).unwrap_or("");
                let Some(col) = name_to_col.get(key.l.as_str()).copied() else {
                    continue;
                };
                rows.push(vec![
                    str_datum(CatalogVal),         // CONSTRAINT_CATALOG
                    str_datum(&schema.o),          // CONSTRAINT_SCHEMA
                    str_datum(&fk.name.o),         // CONSTRAINT_NAME
                    str_datum(CatalogVal),         // TABLE_CATALOG
                    str_datum(&schema.o),          // TABLE_SCHEMA
                    str_datum(&table.name.o),      // TABLE_NAME
                    str_datum(&col.name.o),        // COLUMN_NAME
                    new_int_datum((i + 1) as i64), // ORDINAL_POSITION
                    new_int_datum(1),              // POSITION_IN_UNIQUE_CONSTRAINT
                    str_datum(&fk.ref_schema.o),   // REFERENCED_TABLE_SCHEMA
                    str_datum(&fk.ref_table.o),    // REFERENCED_TABLE_NAME
                    str_datum(fk_ref_col),         // REFERENCED_COLUMN_NAME
                ]);
            }
        }
        rows
    }

    /// `memtableRetriever.updateStatsCacheIfNeed` (`infoschema_reader.go:641-671`).
    // go: memtableRetriever.updateStatsCacheIfNeed L1
    async fn update_stats_cache_if_need(&self, tbls: &[Arc<TableInfo>]) {
        let need_update = self.columns.iter().any(|col| {
            matches!(
                col.name.o.as_str(),
                "AVG_ROW_LENGTH" | "DATA_LENGTH" | "INDEX_LENGTH" | "TABLE_ROWS"
            )
        });
        if !need_update {
            return;
        }
        let Some(handle) = self.stats_handle.as_deref() else {
            return;
        };
        let mut table_ids = Vec::with_capacity(tbls.len());
        for tbl in tbls {
            if let Some(pi) = tbl.get_partition_info() {
                for def in pi.definitions.iter().flatten() {
                    table_ids.push(def.id);
                }
            }
            table_ids.push(tbl.id);
        }
        if let Err(err) = handle.update_table_row_stats_cache(&table_ids).await {
            let err_msg = err.to_string();
            tidb_base::log_warn!(
                "cannot update stats cache for tables",
                "error" => err_msg.as_str(),
            );
        }
    }

    /// `memtableRetriever.setDataFromTables` (`infoschema_reader.go:823-924`).
    // go: memtableRetriever.setDataFromTables L1
    async fn set_data_from_tables(&mut self) -> Result<(), Error> {
        let ex = self
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<InfoSchemaTablesExtractor>())
            .ok_or_else(|| {
                tidb_base::errors::new("wrong extractor type, expected InfoSchemaTablesExtractor")
            })?
            .clone();
        if ex.base.skip_request {
            return Ok(());
        }

        // Fast path for queries referencing only table_catalog / table_schema / table_name
        // without tidb_table_id predicates (`infoschema_reader.go:839-901`).
        if only_schema_or_table_columns(&self.columns)
            && only_schema_or_table_col_predicates(&ex.base.col_predicates)
        {
            let mut rows = Vec::new();
            self.is.iterate_all_table_items(|t| {
                if !ex.has_table_name(&t.table_name.l) {
                    return true;
                }
                if !ex.has_table_schema(&t.db_name.l) {
                    return true;
                }
                if !self.has_priv(&t.db_name.l, &t.table_name.l, mysql::AllPrivMask) {
                    return true;
                }
                rows.push(vec![
                    str_datum(CatalogVal),      // TABLE_CATALOG
                    str_datum(&t.db_name.o),    // TABLE_SCHEMA
                    str_datum(&t.table_name.o), // TABLE_NAME
                    Datum::default(),           // TABLE_TYPE
                    Datum::default(),           // ENGINE
                    Datum::default(),           // VERSION
                    Datum::default(),           // ROW_FORMAT
                    Datum::default(),           // TABLE_ROWS
                    Datum::default(),           // AVG_ROW_LENGTH
                    Datum::default(),           // DATA_LENGTH
                    Datum::default(),           // MAX_DATA_LENGTH
                    Datum::default(),           // INDEX_LENGTH
                    Datum::default(),           // DATA_FREE
                    Datum::default(),           // AUTO_INCREMENT
                    Datum::default(),           // CREATE_TIME
                    Datum::default(),           // UPDATE_TIME
                    Datum::default(),           // CHECK_TIME
                    Datum::default(),           // TABLE_COLLATION
                    Datum::default(),           // CHECKSUM
                    Datum::default(),           // CREATE_OPTIONS
                    Datum::default(),           // TABLE_COMMENT
                    Datum::default(),           // TIDB_TABLE_ID
                    Datum::default(),           // TIDB_ROW_ID_SHARDING_INFO
                    Datum::default(),           // TIDB_PK_TYPE
                    Datum::default(),           // TIDB_PLACEMENT_POLICY_NAME
                    Datum::default(),           // TIDB_TABLE_MODE
                    Datum::default(),           // TIDB_AFFINITY
                ]);
                true
            });
            self.rows = rows;
            return Ok(());
        }

        let (schemas, tables) = list_schemas_and_tables(&ex.base, &self.is).await?;
        self.update_stats_cache_if_need(&tables).await;
        let mut rows = Vec::with_capacity(tables.len());
        for (schema, table) in schemas.into_iter().zip(tables) {
            self.set_data_from_one_table(&schema, &table, &mut rows);
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataFromOneTable` (`infoschema_reader.go:673-792`).
    // go: memtableRetriever.setDataFromOneTable L2 (read-only node has no write auto_increment allocator; returns 0 matching Go getAutoIncrementID unallocated branch)
    fn set_data_from_one_table(
        &self,
        schema: &CIStr,
        table: &TableInfo,
        rows: &mut Vec<Vec<Datum>>,
    ) {
        if !self.has_priv(&schema.l, &table.name.l, mysql::AllPrivMask) {
            return;
        }
        let collation = if table.collate.is_empty() {
            mysql::DefaultCollationName
        } else {
            table.collate.as_str()
        };
        let create_time = new_time_datum(new_time(
            from_go_time(&table.get_update_time().in_loc(&self.time_zone)),
            mysql::TypeDatetime,
            DefaultFsp,
        ));
        let mut pk_type = "NONCLUSTERED";
        if !table.is_view() {
            let create_options = if table.get_partition_info().is_some() {
                "partitioned"
            } else if table.table_cache_status_type == TableCacheStatusEnable {
                "cached=on"
            } else {
                ""
            };
            let auto_inc_id = if has_auto_increment_column(table).0 {
                new_int_datum(get_auto_increment_id(&self.is, table))
            } else {
                Datum::default()
            };
            let mut table_type = "BASE TABLE";
            if is_system_view(&schema.l) {
                table_type = "SYSTEM VIEW";
            }
            if table.is_sequence() {
                table_type = "SEQUENCE";
            }
            if table.has_clustered_index() {
                pk_type = "CLUSTERED";
            }
            let sharding_info = match get_sharding_info(schema, Some(table)) {
                Some(s) => str_datum(&s),
                None => Datum::default(),
            };
            let policy_name = match &table.placement_policy_ref {
                Some(p) => str_datum(&p.name.o),
                None => Datum::default(),
            };
            let affinity = match &table.affinity {
                Some(a) => str_datum(&a.level),
                None => Datum::default(),
            };
            let (row_count, avg_row_length, data_length, index_length) =
                self.row_stats_cache().estimate_data_length(table);

            rows.push(vec![
                str_datum(CatalogVal),             // TABLE_CATALOG
                str_datum(&schema.o),              // TABLE_SCHEMA
                str_datum(&table.name.o),          // TABLE_NAME
                str_datum(table_type),             // TABLE_TYPE
                str_datum("InnoDB"),               // ENGINE
                new_uint_datum(10),                // VERSION
                str_datum("Compact"),              // ROW_FORMAT
                new_uint_datum(row_count),         // TABLE_ROWS
                new_uint_datum(avg_row_length),    // AVG_ROW_LENGTH
                new_uint_datum(data_length),       // DATA_LENGTH
                new_uint_datum(0),                 // MAX_DATA_LENGTH
                new_uint_datum(index_length),      // INDEX_LENGTH
                new_uint_datum(0),                 // DATA_FREE
                auto_inc_id,                       // AUTO_INCREMENT
                create_time,                       // CREATE_TIME
                Datum::default(),                  // UPDATE_TIME
                Datum::default(),                  // CHECK_TIME
                str_datum(collation),              // TABLE_COLLATION
                Datum::default(),                  // CHECKSUM
                str_datum(create_options),         // CREATE_OPTIONS
                str_datum(&table.comment),         // TABLE_COMMENT
                new_int_datum(table.id),           // TIDB_TABLE_ID
                sharding_info,                     // TIDB_ROW_ID_SHARDING_INFO
                str_datum(pk_type),                // TIDB_PK_TYPE
                policy_name,                       // TIDB_PLACEMENT_POLICY_NAME
                str_datum(table.mode.to_string()), // TIDB_TABLE_MODE
                affinity,                          // TIDB_AFFINITY
            ]);
        } else {
            rows.push(vec![
                str_datum(CatalogVal),    // TABLE_CATALOG
                str_datum(&schema.o),     // TABLE_SCHEMA
                str_datum(&table.name.o), // TABLE_NAME
                str_datum("VIEW"),        // TABLE_TYPE
                Datum::default(),         // ENGINE
                Datum::default(),         // VERSION
                Datum::default(),         // ROW_FORMAT
                Datum::default(),         // TABLE_ROWS
                Datum::default(),         // AVG_ROW_LENGTH
                Datum::default(),         // DATA_LENGTH
                Datum::default(),         // MAX_DATA_LENGTH
                Datum::default(),         // INDEX_LENGTH
                Datum::default(),         // DATA_FREE
                Datum::default(),         // AUTO_INCREMENT
                create_time,              // CREATE_TIME
                Datum::default(),         // UPDATE_TIME
                Datum::default(),         // CHECK_TIME
                Datum::default(),         // TABLE_COLLATION
                Datum::default(),         // CHECKSUM
                Datum::default(),         // CREATE_OPTIONS
                str_datum("VIEW"),        // TABLE_COMMENT
                new_int_datum(table.id),  // TIDB_TABLE_ID
                Datum::default(),         // TIDB_ROW_ID_SHARDING_INFO
                str_datum(pk_type),       // TIDB_PK_TYPE
                Datum::default(),         // TIDB_PLACEMENT_POLICY_NAME
                Datum::default(),         // TIDB_TABLE_MODE
                Datum::default(),         // TIDB_AFFINITY
            ]);
        }
    }

    /// `memtableRetriever.setDataFromPartitions` (`infoschema_reader.go:1271-1448`).
    // go: memtableRetriever.setDataFromPartitions L1
    async fn set_data_from_partitions(&mut self) -> Result<(), Error> {
        let ex = self
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<InfoSchemaPartitionsExtractor>())
            .ok_or_else(|| {
                tidb_base::errors::new(
                    "wrong extractor type, expected InfoSchemaPartitionsExtractor",
                )
            })?
            .clone();
        if ex.base.skip_request {
            return Ok(());
        }
        let (schemas, tables) = list_schemas_and_tables(&ex.base, &self.is).await?;
        self.update_stats_cache_if_need(&tables).await;
        let mut rows = Vec::new();
        for (schema, table) in schemas.into_iter().zip(tables) {
            // Note: PARTITIONS checks SelectPriv (infoschema_reader.go:1290), not AllPrivMask.
            if !self.has_priv(&schema.l, &table.name.l, mysql::SelectPriv) {
                continue;
            }
            // Note: Go uses table.GetUpdateTime() directly without .In(loc) (L1293).
            let create_time = new_time_datum(new_time(
                from_go_time(&table.get_update_time()),
                mysql::TypeDatetime,
                DefaultFsp,
            ));
            let affinity = match &table.affinity {
                Some(a) => str_datum(&a.level),
                None => Datum::default(),
            };
            let cache = self.row_stats_cache();
            let Some(pi) = table.get_partition_info() else {
                if ex.has_partition_pred() {
                    continue;
                }
                let row_count = cache.get_table_rows(table.id);
                let (data_length, index_length) =
                    cache.get_data_and_index_length(&table, table.id, row_count);
                let avg_row_length = data_length.checked_div(row_count).unwrap_or(0);
                rows.push(vec![
                    str_datum(CatalogVal),          // TABLE_CATALOG
                    str_datum(&schema.o),           // TABLE_SCHEMA
                    str_datum(&table.name.o),       // TABLE_NAME
                    Datum::default(),               // PARTITION_NAME
                    Datum::default(),               // SUBPARTITION_NAME
                    Datum::default(),               // PARTITION_ORDINAL_POSITION
                    Datum::default(),               // SUBPARTITION_ORDINAL_POSITION
                    Datum::default(),               // PARTITION_METHOD
                    Datum::default(),               // SUBPARTITION_METHOD
                    Datum::default(),               // PARTITION_EXPRESSION
                    Datum::default(),               // SUBPARTITION_EXPRESSION
                    Datum::default(),               // PARTITION_DESCRIPTION
                    new_uint_datum(row_count),      // TABLE_ROWS
                    new_uint_datum(avg_row_length), // AVG_ROW_LENGTH
                    new_uint_datum(data_length),    // DATA_LENGTH
                    Datum::default(),               // MAX_DATA_LENGTH
                    new_uint_datum(index_length),   // INDEX_LENGTH
                    Datum::default(),               // DATA_FREE
                    create_time,                    // CREATE_TIME
                    Datum::default(),               // UPDATE_TIME
                    Datum::default(),               // CHECK_TIME
                    Datum::default(),               // CHECKSUM
                    Datum::default(),               // PARTITION_COMMENT
                    Datum::default(),               // NODEGROUP
                    Datum::default(),               // TABLESPACE_NAME
                    Datum::default(),               // TIDB_PARTITION_ID
                    Datum::default(),               // TIDB_PLACEMENT_POLICY_NAME
                    affinity,                       // TIDB_AFFINITY
                ]);
                continue;
            };

            for (i, def) in pi.definitions.iter().flatten().enumerate() {
                if !ex.has_partition(&def.name.l) {
                    continue;
                }
                let row_count = cache.get_table_rows(def.id);
                let (data_length, index_length) =
                    cache.get_data_and_index_length(&table, def.id, row_count);
                let avg_row_length = data_length.checked_div(row_count).unwrap_or(0);

                let partition_desc = if pi.type_ == PartitionTypeRange {
                    def.less_than.as_deref().unwrap_or(&[]).join(",")
                } else if pi.type_ == PartitionTypeList {
                    let in_vals = def.in_values.as_deref().unwrap_or(&[]);
                    let mut buf = String::new();
                    for (j, vs_opt) in in_vals.iter().enumerate() {
                        if j > 0 {
                            buf.push(',');
                        }
                        let vs = vs_opt.as_deref().unwrap_or(&[]);
                        if vs.len() != 1 {
                            buf.push('(');
                        }
                        buf.push_str(&vs.join(","));
                        if vs.len() != 1 {
                            buf.push(')');
                        }
                    }
                    buf
                } else {
                    String::new()
                };

                // Match Go infoschema_reader.go:1382-1405: compute partition_method /
                // partition_expr (and validate COLUMNS > 0 consistency) inside the loop after
                // HasPartition filtering so filtered-out partitions do not trigger the error.
                let part_cols = pi.columns.as_deref().unwrap_or(&[]);
                let (partition_method, partition_expr) = if !part_cols.is_empty() {
                    let method = match pi.type_ {
                        PartitionTypeRange => "RANGE COLUMNS",
                        PartitionTypeList => "LIST COLUMNS",
                        PartitionTypeKey => "KEY",
                        other => {
                            return Err(tidb_base::errors::new(format!(
                                "Inconsistent partition type, have type {}, but with COLUMNS > 0 ({})",
                                other.to_string(),
                                part_cols.len()
                            )));
                        }
                    };
                    let mut expr_buf = String::new();
                    for (j, col) in part_cols.iter().enumerate() {
                        if j > 0 {
                            expr_buf.push(',');
                        }
                        expr_buf.push('`');
                        expr_buf.push_str(col.to_string());
                        expr_buf.push('`');
                    }
                    (method, expr_buf)
                } else {
                    (pi.type_.to_string(), pi.expr.clone())
                };

                let policy_name = match &def.placement_policy_ref {
                    Some(p) => str_datum(&p.name.o),
                    None => Datum::default(),
                };
                rows.push(vec![
                    str_datum(CatalogVal),          // TABLE_CATALOG
                    str_datum(&schema.o),           // TABLE_SCHEMA
                    str_datum(&table.name.o),       // TABLE_NAME
                    str_datum(&def.name.o),         // PARTITION_NAME
                    Datum::default(),               // SUBPARTITION_NAME
                    new_int_datum((i + 1) as i64),  // PARTITION_ORDINAL_POSITION
                    Datum::default(),               // SUBPARTITION_ORDINAL_POSITION
                    str_datum(partition_method),    // PARTITION_METHOD
                    Datum::default(),               // SUBPARTITION_METHOD
                    str_datum(&partition_expr),     // PARTITION_EXPRESSION
                    Datum::default(),               // SUBPARTITION_EXPRESSION
                    str_datum(&partition_desc),     // PARTITION_DESCRIPTION
                    new_uint_datum(row_count),      // TABLE_ROWS
                    new_uint_datum(avg_row_length), // AVG_ROW_LENGTH
                    new_uint_datum(data_length),    // DATA_LENGTH
                    new_uint_datum(0),              // MAX_DATA_LENGTH
                    new_uint_datum(index_length),   // INDEX_LENGTH
                    new_uint_datum(0),              // DATA_FREE
                    create_time.clone(),            // CREATE_TIME
                    Datum::default(),               // UPDATE_TIME
                    Datum::default(),               // CHECK_TIME
                    Datum::default(),               // CHECKSUM
                    str_datum(&def.comment),        // PARTITION_COMMENT
                    Datum::default(),               // NODEGROUP
                    Datum::default(),               // TABLESPACE_NAME
                    new_int_datum(def.id),          // TIDB_PARTITION_ID
                    policy_name,                    // TIDB_PLACEMENT_POLICY_NAME
                    affinity.clone(),               // TIDB_AFFINITY
                ]);
            }
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataFromCheckConstraints` (`infoschema_reader.go:928-969`).
    // go: memtableRetriever.setDataFromCheckConstraints L1
    async fn set_data_from_check_constraints(&mut self) -> Result<(), Error> {
        let ex = self
            .extractor
            .as_deref()
            .and_then(|e| {
                e.as_any()
                    .downcast_ref::<InfoSchemaCheckConstraintsExtractor>()
            })
            .cloned()
            .ok_or_else(|| {
                tidb_base::errors::new(
                    "wrong extractor type, expected InfoSchemaCheckConstraintsExtractor",
                )
            })?;
        if ex.base.skip_request {
            return Ok(());
        }
        let mut rows = Vec::new();
        for schema in list_schemas(&ex.base, &self.is) {
            let tables = self
                .is
                .schema_table_infos(Ctx::background(), &schema)
                .await?;
            for table in tables.into_iter().flatten() {
                let Some(constraints) = &table.constraints else {
                    continue;
                };
                if constraints.is_empty() {
                    continue;
                }
                if !self.has_priv(&schema.l, &table.name.l, mysql::SelectPriv) {
                    continue;
                }
                for constraint in constraints {
                    if constraint.state != StatePublic {
                        continue;
                    }
                    if !ex.has_constraint(&constraint.name.l) {
                        continue;
                    }
                    let check_clause = format!("({})", constraint.expr_string);
                    let record = vec![
                        str_datum(CatalogVal),         // CONSTRAINT_CATALOG
                        str_datum(&schema.o),          // CONSTRAINT_SCHEMA
                        str_datum(&constraint.name.o), // CONSTRAINT_NAME
                        str_datum(&check_clause),      // CHECK_CLAUSE
                    ];
                    self.record_memory_consume(&record)?;
                    rows.push(record);
                }
            }
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataFromTiDBCheckConstraints` (`infoschema_reader.go:973-1015`).
    // go: memtableRetriever.setDataFromTiDBCheckConstraints L1
    async fn set_data_from_tidb_check_constraints(&mut self) -> Result<(), Error> {
        let ex = self
            .extractor
            .as_deref()
            .and_then(|e| {
                e.as_any()
                    .downcast_ref::<InfoSchemaTiDBCheckConstraintsExtractor>()
            })
            .cloned()
            .ok_or_else(|| {
                tidb_base::errors::new(
                    "wrong extractor type, expected InfoSchemaTiDBCheckConstraintsExtractor",
                )
            })?;
        if ex.base.skip_request {
            return Ok(());
        }
        let (schemas, tables) = list_schemas_and_tables(&ex.base, &self.is).await?;
        let mut rows = Vec::new();
        for (schema, table) in schemas.into_iter().zip(tables) {
            let Some(constraints) = &table.constraints else {
                continue;
            };
            if constraints.is_empty() {
                continue;
            }
            if !self.has_priv(&schema.l, &table.name.l, mysql::SelectPriv) {
                continue;
            }
            for constraint in constraints {
                if constraint.state != StatePublic {
                    continue;
                }
                if !ex.has_constraint(&constraint.name.l) {
                    continue;
                }
                let check_clause = format!("({})", constraint.expr_string);
                let record = vec![
                    str_datum(CatalogVal),         // CONSTRAINT_CATALOG
                    str_datum(&schema.o),          // CONSTRAINT_SCHEMA
                    str_datum(&constraint.name.o), // CONSTRAINT_NAME
                    str_datum(&check_clause),      // CHECK_CLAUSE
                    str_datum(&table.name.o),      // TABLE_NAME
                    new_int_datum(table.id),       // TABLE_ID
                ];
                self.record_memory_consume(&record)?;
                rows.push(record);
            }
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataFromViews` (`infoschema_reader.go:1571-1618`).
    // go: memtableRetriever.setDataFromViews L1
    async fn set_data_from_views(&mut self) -> Result<(), Error> {
        let ex = self
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<InfoSchemaViewsExtractor>())
            .cloned()
            .ok_or_else(|| {
                tidb_base::errors::new("wrong extractor type, expected InfoSchemaIndexesExtractor")
            })?;
        if ex.base.skip_request {
            return Ok(());
        }
        let (schemas, tables) = list_schemas_and_tables(&ex.base, &self.is).await?;
        let mut rows = Vec::with_capacity(tables.len());
        for (schema, table) in schemas.into_iter().zip(tables) {
            if !table.is_view() {
                continue;
            }
            let Some(view) = &table.view else {
                continue;
            };
            let collation = if table.collate.is_empty() {
                mysql::DefaultCollationName
            } else {
                table.collate.as_str()
            };
            let charset = if table.charset.is_empty() {
                mysql::DefaultCharset
            } else {
                table.charset.as_str()
            };
            if !self.has_priv(&schema.l, &table.name.l, mysql::AllPrivMask) {
                continue;
            }
            let definer = view
                .definer
                .as_deref()
                .map_or_else(String::new, |d| d.to_string());
            let record = vec![
                str_datum(CatalogVal),                    // TABLE_CATALOG
                str_datum(&schema.o),                     // TABLE_SCHEMA
                str_datum(&table.name.o),                 // TABLE_NAME
                str_datum(&view.select_stmt),             // VIEW_DEFINITION
                str_datum(view.check_option.to_string()), // CHECK_OPTION
                str_datum("NO"),                          // IS_UPDATABLE
                str_datum(&definer),                      // DEFINER
                str_datum(view.security.to_string()),     // SECURITY_TYPE
                str_datum(charset),                       // CHARACTER_SET_CLIENT
                str_datum(collation),                     // COLLATION_CONNECTION
            ];
            self.record_memory_consume(&record)?;
            rows.push(record);
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataFromEngines` (`infoschema_reader.go:1761-1774`).
    // go: memtableRetriever.setDataFromEngines L1
    fn set_data_from_engines(&mut self) -> Result<(), Error> {
        let record = vec![
            str_datum("InnoDB"),                                                     // ENGINE
            str_datum("DEFAULT"),                                                    // SUPPORT
            str_datum("Supports transactions, row-level locking, and foreign keys"), // COMMENT
            str_datum("YES"),                                                        // TRANSACTIONS
            str_datum("YES"),                                                        // XA
            str_datum("YES"),                                                        // SAVEPOINTS
        ];
        self.record_memory_consume(&record)?;
        self.rows = vec![record];
        Ok(())
    }

    /// `memtableRetriever.setDataFromCharacterSets` (`infoschema_reader.go:1776-1785`).
    // go: memtableRetriever.setDataFromCharacterSets L1
    fn set_data_from_character_sets(&mut self) -> Result<(), Error> {
        let charsets = gocharset::get_supported_charsets();
        let mut rows = Vec::with_capacity(charsets.len());
        for cs in charsets {
            let record = vec![
                str_datum(&cs.name),
                str_datum(&cs.default_collation()),
                str_datum(&cs.desc),
                new_int_datum(cs.maxlen as i64),
            ];
            self.record_memory_consume(&record)?;
            rows.push(record);
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataFromCollations` (`infoschema_reader.go:1787-1801`).
    // go: memtableRetriever.setDataFromCollations L1
    fn set_data_from_collations(&mut self) -> Result<(), Error> {
        let collations = get_supported_collations();
        let mut rows = Vec::with_capacity(collations.len());
        for coll in collations {
            let is_default = if coll.is_default() { "Yes" } else { "" };
            let record = vec![
                str_datum(&coll.name),
                str_datum(&coll.charset_name),
                new_int_datum(coll.id as i64),
                str_datum(is_default),
                str_datum("Yes"),
                new_int_datum(coll.sortlen as i64),
                str_datum(&coll.pad_attribute),
            ];
            self.record_memory_consume(&record)?;
            rows.push(record);
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.dataForCollationCharacterSetApplicability` (`infoschema_reader.go:1803-1812`).
    // go: memtableRetriever.dataForCollationCharacterSetApplicability L1
    fn data_for_collation_character_set_applicability(&mut self) -> Result<(), Error> {
        let collations = get_supported_collations();
        let mut rows = Vec::with_capacity(collations.len());
        for coll in collations {
            let record = vec![str_datum(&coll.name), str_datum(&coll.charset_name)];
            self.record_memory_consume(&record)?;
            rows.push(record);
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataFromTableConstraints` (`infoschema_reader.go:2272-2358`).
    // go: memtableRetriever.setDataFromTableConstraints L1
    async fn set_data_from_table_constraints(&mut self) -> Result<(), Error> {
        let ex = self
            .extractor
            .as_deref()
            .and_then(|e| {
                e.as_any()
                    .downcast_ref::<InfoSchemaTableConstraintsExtractor>()
            })
            .cloned()
            .ok_or_else(|| {
                tidb_base::errors::new("wrong extractor type, expected InfoSchemaIndexesExtractor")
            })?;
        if ex.base.skip_request {
            return Ok(());
        }
        let (schemas, tables) = list_schemas_and_tables(&ex.base, &self.is).await?;
        let mut rows = Vec::with_capacity(tables.len());
        for (schema, tbl) in schemas.into_iter().zip(tables) {
            if !ex.has_constraint_schema(&schema.l) {
                continue;
            }
            if !self.has_priv(&schema.l, &tbl.name.l, mysql::AllPrivMask) {
                continue;
            }
            if tbl.pk_is_handle && ex.has_primary_key() {
                let record = vec![
                    str_datum(CatalogVal),            // CONSTRAINT_CATALOG
                    str_datum(&schema.o),             // CONSTRAINT_SCHEMA
                    str_datum(mysql::PrimaryKeyName), // CONSTRAINT_NAME
                    str_datum(&schema.o),             // TABLE_SCHEMA
                    str_datum(&tbl.name.o),           // TABLE_NAME
                    str_datum(PrimaryKeyType),        // CONSTRAINT_TYPE
                ];
                self.record_memory_consume(&record)?;
                rows.push(record);
            }
            for idx in tbl.indices.iter().flatten() {
                let (cname, filter_name, ctype) = if idx.primary {
                    (
                        mysql::PrimaryKeyName,
                        LOWER_PRIMARY_KEY_NAME,
                        PrimaryKeyType,
                    )
                } else if idx.unique {
                    (idx.name.o.as_str(), idx.name.l.as_str(), UniqueKeyType)
                } else {
                    continue;
                };
                if !ex.has_constraint(filter_name) {
                    continue;
                }
                let record = vec![
                    str_datum(CatalogVal),  // CONSTRAINT_CATALOG
                    str_datum(&schema.o),   // CONSTRAINT_SCHEMA
                    str_datum(cname),       // CONSTRAINT_NAME
                    str_datum(&schema.o),   // TABLE_SCHEMA
                    str_datum(&tbl.name.o), // TABLE_NAME
                    str_datum(ctype),       // CONSTRAINT_TYPE
                ];
                self.record_memory_consume(&record)?;
                rows.push(record);
            }
            for fk in tbl.foreign_keys.iter().flatten() {
                if !ex.has_constraint(&fk.name.l) {
                    continue;
                }
                let record = vec![
                    str_datum(CatalogVal),     // CONSTRAINT_CATALOG
                    str_datum(&schema.o),      // CONSTRAINT_SCHEMA
                    str_datum(&fk.name.o),     // CONSTRAINT_NAME
                    str_datum(&schema.o),      // TABLE_SCHEMA
                    str_datum(&tbl.name.o),    // TABLE_NAME
                    str_datum(ForeignKeyType), // CONSTRAINT_TYPE
                ];
                self.record_memory_consume(&record)?;
                rows.push(record);
            }
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataForPseudoProfiling` (`infoschema_reader.go:2688-2713`).
    // go: memtableRetriever.setDataForPseudoProfiling L2 (profiling sysvar captured in build_mem_table, N2)
    fn set_data_for_pseudo_profiling(&mut self) -> Result<(), Error> {
        if self.profiling_enabled {
            let mut dec_zero = MyDecimal::default();
            dec_zero.from_int(0);
            let row = vec![
                new_int_datum(0),            // QUERY_ID
                new_int_datum(0),            // SEQ
                str_datum(""),               // STATE
                new_decimal_datum(dec_zero), // DURATION
                new_decimal_datum(dec_zero), // CPU_USER
                new_decimal_datum(dec_zero), // CPU_SYSTEM
                new_int_datum(0),            // CONTEXT_VOLUNTARY
                new_int_datum(0),            // CONTEXT_INVOLUNTARY
                new_int_datum(0),            // BLOCK_OPS_IN
                new_int_datum(0),            // BLOCK_OPS_OUT
                new_int_datum(0),            // MESSAGES_SENT
                new_int_datum(0),            // MESSAGES_RECEIVED
                new_int_datum(0),            // PAGE_FAULTS_MAJOR
                new_int_datum(0),            // PAGE_FAULTS_MINOR
                new_int_datum(0),            // SWAPS
                str_datum(""),               // SOURCE_FUNCTION
                str_datum(""),               // SOURCE_FILE
                new_int_datum(0),            // SOURCE_LINE
            ];
            self.record_memory_consume(&row)?;
            self.rows.push(row);
        }
        Ok(())
    }

    /// `memtableRetriever.setDataFromSequences` (`infoschema_reader.go:2745-2785`).
    // go: memtableRetriever.setDataFromSequences L1
    async fn set_data_from_sequences(&mut self) -> Result<(), Error> {
        let ex = self
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<InfoSchemaSequenceExtractor>())
            .cloned()
            .ok_or_else(|| {
                tidb_base::errors::new("wrong extractor type, expected InfoSchemaSequenceExtractor")
            })?;
        if ex.base.skip_request {
            return Ok(());
        }
        let (schemas, tables) = list_schemas_and_tables(&ex.base, &self.is).await?;
        let mut rows = Vec::with_capacity(tables.len());
        for (schema, table) in schemas.into_iter().zip(tables) {
            if !table.is_sequence() {
                continue;
            }
            let Some(seq) = &table.sequence else {
                continue;
            };
            if !self.has_priv(&schema.l, &table.name.l, mysql::AllPrivMask) {
                continue;
            }
            let record = vec![
                str_datum(CatalogVal),               // TABLE_CATALOG
                str_datum(&schema.o),                // SEQUENCE_SCHEMA
                str_datum(&table.name.o),            // SEQUENCE_NAME
                new_int_datum(i64::from(seq.cache)), // CACHE
                new_int_datum(seq.cache_value),      // CACHE_VALUE
                new_int_datum(i64::from(seq.cycle)), // CYCLE
                new_int_datum(seq.increment),        // INCREMENT
                new_int_datum(seq.max_value),        // MAX_VALUE
                new_int_datum(seq.min_value),        // MIN_VALUE
                new_int_datum(seq.start),            // START
                str_datum(&seq.comment),             // COMMENT
            ];
            self.record_memory_consume(&record)?;
            rows.push(record);
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataFromPlacementPolicies` (`infoschema_reader.go:3779-3816`).
    // go: memtableRetriever.setDataFromPlacementPolicies L1 [M-MAPORDER]
    fn set_data_from_placement_policies(&mut self) -> Result<(), Error> {
        let mut placement_policies = self.is.base().all_placement_policies();
        placement_policies.sort_by_key(|p| p.id);
        let mut rows = Vec::with_capacity(placement_policies.len());
        for policy in placement_policies {
            let settings = policy.placement_settings.as_deref();
            let raw_followers = settings.map_or(0, |s| s.followers);
            let follower_cnt = if raw_followers == 0 { 2 } else { raw_followers };
            let learners = settings.map_or(0, |s| s.learners);
            let row = vec![
                new_int_datum(policy.id),
                str_datum(CatalogVal),
                str_datum(&policy.name.o),
                str_datum(settings.map_or("", |s| s.primary_region.as_str())),
                str_datum(settings.map_or("", |s| s.regions.as_str())),
                str_datum(settings.map_or("", |s| s.constraints.as_str())),
                str_datum(settings.map_or("", |s| s.leader_constraints.as_str())),
                str_datum(settings.map_or("", |s| s.follower_constraints.as_str())),
                str_datum(settings.map_or("", |s| s.learner_constraints.as_str())),
                str_datum(settings.map_or("", |s| s.schedule.as_str())),
                new_uint_datum(follower_cnt),
                new_uint_datum(learners),
            ];
            self.record_memory_consume(&row)?;
            rows.push(row);
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataFromKeywords` (`infoschema_reader.go:3972-3981`).
    // go: memtableRetriever.setDataFromKeywords L1
    fn set_data_from_keywords(&mut self) -> Result<(), Error> {
        let mut rows = Vec::with_capacity(tidb_parser::KEYWORDS_INFO.len());
        for &(word, reserved) in tidb_parser::KEYWORDS_INFO {
            let row = vec![str_datum(word), new_int_datum(i64::from(reserved))];
            self.record_memory_consume(&row)?;
            rows.push(row);
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataFromUserPrivileges` (`infoschema_reader.go:1924-1928`).
    // go: memtableRetriever.setDataFromUserPrivileges L2 (returns empty set when privilege_manager or user is None to avoid Go nil deref on internal sessions)
    fn set_data_from_user_privileges(&mut self) {
        let (Some(pm), Some(user)) = (&self.privilege_manager, &self.user) else {
            return;
        };
        self.rows = pm.user_privileges_table(&self.active_roles, &user.username, &user.hostname);
    }

    /// `memtableRetriever.setDataFromColumnPrivileges` (`infoschema_reader.go:4049-4062`).
    // go: memtableRetriever.setDataFromColumnPrivileges L1
    fn set_data_from_column_privileges(&mut self) -> Result<(), Error> {
        let Some(pm) = &self.privilege_manager else {
            return Ok(());
        };
        self.rows = pm.fetch_column_privileges(&self.active_roles, self.user.as_ref())?;
        Ok(())
    }

    /// `memtableRetriever.setDataFromTablePrivileges` (`infoschema_reader.go:4064-4077`).
    // go: memtableRetriever.setDataFromTablePrivileges L1
    fn set_data_from_table_privileges(&mut self) -> Result<(), Error> {
        let Some(pm) = &self.privilege_manager else {
            return Ok(());
        };
        self.rows = pm.fetch_table_privileges(&self.active_roles, self.user.as_ref())?;
        Ok(())
    }

    /// `memtableRetriever.setDataFromSchemaPrivileges` (`infoschema_reader.go:4079-4092`).
    // go: memtableRetriever.setDataFromSchemaPrivileges L1
    fn set_data_from_schema_privileges(&mut self) -> Result<(), Error> {
        let Some(pm) = &self.privilege_manager else {
            return Ok(());
        };
        self.rows = pm.fetch_schema_privileges(&self.active_roles, self.user.as_ref())?;
        Ok(())
    }

    /// `memtableRetriever.setDataForProcessList` (`infoschema_reader.go:1898-1922`).
    ///
    /// Go iterates `sm.ShowProcessList()` (`map[uint64]*ProcessInfo`) in random order; Rust sorts
    /// by ascending session `ID` for deterministic output (`[M-MAPORDER]`).
    // go: memtableRetriever.setDataForProcessList L1 [M-MAPORDER]
    fn set_data_for_process_list(&mut self) -> Result<(), Error> {
        let Some(sm) = self.session_manager.clone() else {
            return Ok(());
        };
        let has_process_priv = self.has_priv("", "", mysql::ProcessPriv);
        let login_username = self.user.as_ref().map(|u| u.username.clone());
        let mut pl: Vec<_> = sm.show_process_list().into_values().collect();
        pl.sort_by_key(|pi| pi.id);

        let mut records = Vec::with_capacity(pl.len());
        for pi in pl {
            if !has_process_priv
                && let Some(ref login) = login_username
                && pi.user != *login
            {
                continue;
            }
            let record = pi.to_row(&self.stmt_time_zone);
            self.record_memory_consume(&record)?;
            records.push(record);
        }
        self.rows = records;
        Ok(())
    }

    /// `memtableRetriever.setDataForClientErrorsSummary` (`infoschema_reader.go:2836-2908`).
    ///
    /// Go iterates `errno.{GlobalStats,UserStats,HostStats}` maps in random order; Rust sorts by
    /// ascending key for deterministic output (`[M-MAPORDER]`). Privilege denial (`1227`) is
    /// enforced here at execution time (not plan time) so `EXPLAIN` and `LIMIT 0` match Go.
    // go: memtableRetriever.setDataForClientErrorsSummary L1 [M-MAPORDER]
    fn set_data_for_client_errors_summary(&mut self, table_name: &str) -> Result<(), Error> {
        let has_process_priv = self.has_priv("", "", mysql::ProcessPriv);
        let login_username = self.user.as_ref().map(|u| u.username.clone());
        let mut rows = Vec::new();
        match table_name {
            TableClientErrorsSummaryGlobal => {
                if !has_process_priv {
                    return Err(ErrSpecificAccessDenied.gen_with_stack_by_args(go_args!["PROCESS"]));
                }
                let mut entries: Vec<_> = errno::global_stats().into_iter().collect();
                entries.sort_by_key(|(code, _)| *code);
                for (code, summary) in entries {
                    let first_seen = new_time(
                        from_go_time(&system_time_to_go_time_local(summary.first_seen)),
                        mysql::TypeTimestamp,
                        DefaultFsp,
                    );
                    let last_seen_go = summary
                        .last_seen
                        .map(system_time_to_go_time_local)
                        .unwrap_or_else(gotime::Time::zero);
                    let last_seen = new_time(
                        from_go_time(&last_seen_go),
                        mysql::TypeTimestamp,
                        DefaultFsp,
                    );
                    let msg = MySQLErrName.get(&code).map_or("", |m| m.raw);
                    let row = vec![
                        new_int_datum(code as i64),
                        str_datum(msg),
                        new_int_datum(summary.error_count as i64),
                        new_int_datum(summary.warning_count as i64),
                        new_time_datum(first_seen),
                        new_time_datum(last_seen),
                    ];
                    self.record_memory_consume(&row)?;
                    rows.push(row);
                }
            }
            TableClientErrorsSummaryByUser => {
                let mut users: Vec<_> = errno::user_stats().into_iter().collect();
                users.sort_by(|(a, _), (b, _)| a.cmp(b));
                for (user, agg) in users {
                    if !has_process_priv
                        && let Some(ref login) = login_username
                        && *login != user
                    {
                        continue;
                    }
                    let mut entries: Vec<_> = agg.into_iter().collect();
                    entries.sort_by_key(|(code, _)| *code);
                    for (code, summary) in entries {
                        let first_seen = new_time(
                            from_go_time(&system_time_to_go_time_local(summary.first_seen)),
                            mysql::TypeTimestamp,
                            DefaultFsp,
                        );
                        let last_seen_go = summary
                            .last_seen
                            .map(system_time_to_go_time_local)
                            .unwrap_or_else(gotime::Time::zero);
                        let last_seen = new_time(
                            from_go_time(&last_seen_go),
                            mysql::TypeTimestamp,
                            DefaultFsp,
                        );
                        let msg = MySQLErrName.get(&code).map_or("", |m| m.raw);
                        let row = vec![
                            str_datum(&user),
                            new_int_datum(code as i64),
                            str_datum(msg),
                            new_int_datum(summary.error_count as i64),
                            new_int_datum(summary.warning_count as i64),
                            new_time_datum(first_seen),
                            new_time_datum(last_seen),
                        ];
                        self.record_memory_consume(&row)?;
                        rows.push(row);
                    }
                }
            }
            TableClientErrorsSummaryByHost => {
                if !has_process_priv {
                    return Err(ErrSpecificAccessDenied.gen_with_stack_by_args(go_args!["PROCESS"]));
                }
                let mut hosts: Vec<_> = errno::host_stats().into_iter().collect();
                hosts.sort_by(|(a, _), (b, _)| a.cmp(b));
                for (host, agg) in hosts {
                    let mut entries: Vec<_> = agg.into_iter().collect();
                    entries.sort_by_key(|(code, _)| *code);
                    for (code, summary) in entries {
                        let first_seen = new_time(
                            from_go_time(&system_time_to_go_time_local(summary.first_seen)),
                            mysql::TypeTimestamp,
                            DefaultFsp,
                        );
                        let last_seen_go = summary
                            .last_seen
                            .map(system_time_to_go_time_local)
                            .unwrap_or_else(gotime::Time::zero);
                        let last_seen = new_time(
                            from_go_time(&last_seen_go),
                            mysql::TypeTimestamp,
                            DefaultFsp,
                        );
                        let msg = MySQLErrName.get(&code).map_or("", |m| m.raw);
                        let row = vec![
                            str_datum(&host),
                            new_int_datum(code as i64),
                            str_datum(msg),
                            new_int_datum(summary.error_count as i64),
                            new_int_datum(summary.warning_count as i64),
                            new_time_datum(first_seen),
                            new_time_datum(last_seen),
                        ];
                        self.record_memory_consume(&row)?;
                        rows.push(row);
                    }
                }
            }
            _ => {}
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataForTrxSummary` (`infoschema_reader.go:2910-2921`).
    ///
    /// Returns 0 rows silently when the caller lacks `PROCESS` privilege (matching Go).
    // go: memtableRetriever.setDataForTrxSummary L1
    fn set_data_for_trx_summary(&mut self) -> Result<(), Error> {
        if !self.has_priv("", "", mysql::ProcessPriv) {
            return Ok(());
        }
        let rows = tidb_sessionctx::txninfo::RECORDER.dump_trx_summary();
        for row in &rows {
            self.record_memory_consume(row)?;
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataForMemoryUsage` (`infoschema_reader.go:2936-2964`).
    ///
    /// Matches Go v8.5.8 column semantics exactly: `SESSION_KILL_LAST` is `NULL` when zero, while
    /// `GC_LAST` formats Go's zero `time.Time{}` as `0001-01-01 00:00:00` (non-`NULL`).
    // go: memtableRetriever.setDataForMemoryUsage L1
    fn set_data_for_memory_usage(&mut self) -> Result<(), Error> {
        let snap = self.memory_usage_snapshot.clone().unwrap_or_default();
        let r = read_mem_stats();
        let current_ops = if TriggerMemoryLimitGC.load(Ordering::Relaxed) || snap.is_killing {
            str_datum("shrink")
        } else {
            Datum::default()
        };
        let session_kill_last_datum = match snap.session_kill_last {
            Some(t) => new_time_datum(new_time(
                from_go_time(&system_time_to_go_time_local(t)),
                mysql::TypeDatetime,
                0,
            )),
            None => Datum::default(),
        };
        let gc_last_go = MemoryLimitGCLast
            .load_full()
            .map(|t| system_time_to_go_time_local(*t))
            .unwrap_or_else(gotime::Time::zero);
        let gc_last = new_time(from_go_time(&gc_last_go), mysql::TypeDatetime, 0);

        let row = vec![
            new_int_datum(get_mem_total_ignore_err() as i64),
            new_int_datum(ServerMemoryLimit.load(Ordering::Relaxed) as i64),
            new_int_datum(r.heap_inuse as i64),
            new_int_datum(snap.memory_max_used as i64),
            current_ops,
            session_kill_last_datum,
            new_int_datum(snap.session_kill_total),
            new_time_datum(gc_last),
            new_int_datum(MemoryLimitGCTotal.load(Ordering::Relaxed)),
            new_int_datum(GlobalDiskUsageTracker.bytes_consumed()),
            new_int_datum(QueryForceDisk.load(Ordering::Relaxed)),
        ];
        self.record_memory_consume(&row)?;
        self.rows.push(row);
        Ok(())
    }

    /// `memtableRetriever.setDataForMemoryUsageOpsHistory` (`infoschema_reader.go:2979-2985`).
    ///
    /// Matches Go `servermemorylimit.go:217-247`: empty `DB` becomes SQL `NULL` while empty
    /// `SQL_TEXT` remains `""`.
    // go: memtableRetriever.setDataForMemoryUsageOpsHistory L1
    fn set_data_for_memory_usage_ops_history(&mut self) -> Result<(), Error> {
        let entries = self.memory_usage_ops_history.take().unwrap_or_default();
        let mut rows = Vec::with_capacity(entries.len());
        for info in entries {
            let kill_time = new_time(
                from_go_time(&system_time_to_go_time_local(info.time)),
                mysql::TypeDatetime,
                0,
            );
            let db_datum = if info.db.is_empty() {
                Datum::default()
            } else {
                str_datum(&info.db)
            };
            let row = vec![
                new_time_datum(kill_time),
                str_datum(info.ops),
                new_uint_datum(info.memory_limit),
                new_uint_datum(info.memory_current),
                new_uint_datum(info.process_id),
                new_int_datum(info.mem),
                new_int_datum(info.disk),
                str_datum(&info.client),
                db_datum,
                str_datum(&info.user),
                str_datum(&info.sql_digest),
                str_datum(&info.sql_text),
            ];
            self.record_memory_consume(&row)?;
            rows.push(row);
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataFromRunawayWatches` (`infoschema_reader.go:3818-3846`).
    ///
    /// Option A (`specs/D12.13-infoschema-reader/runtime-local-diag-spec.md` §3.2): reads active,
    /// deduplicated watches directly from `mysql.tidb_runaway_watch` at a fresh TSO snapshot via
    /// `Domain::fetch_runaway_watches` in [`crate::memtable_reader::build_mem_table`] (zero
    /// internal SQL, zero write side effects). Known differences vs Go:
    /// - Row order is deterministic by `(start_time, id ASC)` (`[M-MAPORDER]`, Go iterates
    ///   `ttlcache.Items()` map order).
    /// - Deduplication uses the structured tuple key `(resource_group_name, watch_text)`
    ///   (`R97` / #1216) instead of Go's ambiguous `ResourceGroupName + "/" + WatchText`.
    /// - Scan errors propagate to the query instead of Go's log-and-swallow cached fallback
    ///   (`infoschema_reader.go:3820-3823`), as Option A keeps no in-memory cache.
    // go: memtableRetriever.setDataFromRunawayWatches L2 ([M-MAPORDER] delegates to Domain::fetch_runaway_watches backed by RunawayManager incremental sync + cached fallback on sync error, deterministic order, R97/#1216 tuple key)
    fn set_data_from_runaway_watches(&mut self) -> Result<(), Error> {
        let rows = self.precomputed_rows.take().unwrap_or_default();
        for row in &rows {
            self.record_memory_consume(row)?;
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataForMetricTables` (`infoschema_reader.go:1930-1950`).
    // go: memtableRetriever.setDataForMetricTables L1
    fn set_data_for_metric_tables(&mut self) -> Result<(), Error> {
        let mut tables: Vec<_> = METRIC_TABLE_MAP.iter().collect();
        tables.sort_by_key(|(name, _)| *name);
        let mut rows = Vec::with_capacity(tables.len());
        for (name, schema) in tables {
            let record = vec![
                str_datum(name),
                str_datum(schema.prom_ql),
                str_datum(&schema.labels.join(",")),
                tidb_types::datum::new_float64_datum(schema.quantile),
                str_datum(schema.comment),
            ];
            self.record_memory_consume(&record)?;
            rows.push(record);
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataForServersInfo` (`infoschema_reader.go:2715-2743`).
    ///
    /// Server info entries are fetched via `SessionContext::fetch_all_server_info` in
    /// [`crate::memtable_reader::build_mem_table`] (N2, with `--schema-sync=false` local fallback).
    /// Row order is deterministic by `ddl_id` (`[M-MAPORDER]`).
    // go: memtableRetriever.setDataForServersInfo L2 ([M-MAPORDER] fetched via SessionContext::fetch_all_server_info in build_mem_table, N2; sorted by ddl_id)
    fn set_data_for_servers_info(&mut self) -> Result<(), Error> {
        let rows = self.precomputed_rows.take().unwrap_or_default();
        for row in &rows {
            self.record_memory_consume(row)?;
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.dataForTiKVStoreStatus` (`infoschema_reader.go:1620-1684`).
    // go: memtableRetriever.dataForTiKVStoreStatus L2 (uses Storage::diag_storage PD HTTP facade via Helper::from_storage)
    async fn data_for_tikv_store_status(&mut self) -> Result<(), Error> {
        let Some(store) = self
            .store
            .as_ref()
            .filter(|s| s.diag_storage().is_some())
            .cloned()
        else {
            return Err(tidb_base::errors::new(
                "Information about TiKV store status can be gotten only when the storage is TiKV",
            ));
        };
        let tikv_helper = tidb_store::driver::helper::Helper::from_storage(store);
        let pd_cli = tikv_helper.try_get_pd_http_client()?;
        let stores_stat = pd_cli.get_stores().await?;
        let hide = crate::glue::hides_instance_details(
            self.privilege_manager.as_deref(),
            &self.active_roles,
        );
        for store_stat in stores_stat.stores {
            let label_json_bytes = store_stat.store.labels_json_bytes()?;
            let mut bj = tidb_types::json::BinaryJSON::default();
            bj.unmarshal_json(&label_json_bytes)?;
            let mut label_datum = Datum::default();
            label_datum.set_mysql_json(bj);

            let start_ts = parse_pd_rfc3339_datetime(&store_stat.status.start_ts)?;
            let last_hb_ts = parse_pd_rfc3339_datetime(&store_stat.status.last_heartbeat_ts)?;

            let mut row = vec![
                new_int_datum(store_stat.store.id),
                str_datum(&store_stat.store.address),
                new_int_datum(store_stat.store.state),
                str_datum(&store_stat.store.state_name),
                label_datum,
                str_datum(&store_stat.store.version),
                str_datum(&store_stat.status.capacity),
                str_datum(&store_stat.status.available),
                new_int_datum(store_stat.status.leader_count),
                tidb_types::datum::new_float64_datum(store_stat.status.leader_weight),
                tidb_types::datum::new_float64_datum(store_stat.status.leader_score),
                new_int_datum(store_stat.status.leader_size),
                new_int_datum(store_stat.status.region_count),
                tidb_types::datum::new_float64_datum(store_stat.status.region_weight),
                tidb_types::datum::new_float64_datum(store_stat.status.region_score),
                new_int_datum(store_stat.status.region_size),
                new_time_datum(start_ts),
                new_time_datum(last_hb_ts),
                str_datum(&store_stat.status.uptime),
            ];
            if hide {
                // Patch out IP addresses etc if the user does not have the RESTRICTED_TABLES_ADMIN
                // privilege: ADDRESS, CAPACITY, AVAILABLE, START_TS, UPTIME.
                for i in [1, 6, 7, 16, 18] {
                    row[i] = Datum::default();
                }
            }
            self.record_memory_consume(&row)?;
            self.rows.push(row);
        }
        Ok(())
    }

    /// `memtableRetriever.setDataForTiKVRegionStatus` (`infoschema_reader.go:2054-2118`).
    // go: memtableRetriever.setDataForTiKVRegionStatus L2 (uses Storage::diag_storage PD HTTP facade via Helper::from_storage, N2)
    async fn set_data_for_tikv_region_status(&mut self) -> Result<(), Error> {
        let Some(store) = self
            .store
            .as_ref()
            .filter(|s| s.diag_storage().is_some())
            .cloned()
        else {
            return Err(tidb_base::errors::new(
                "Information about TiKV region status can be gotten only when the storage is TiKV",
            ));
        };
        let tikv_helper = tidb_store::driver::helper::Helper::from_storage(store);
        let domain_is = Arc::clone(self.domain_is.as_ref().unwrap_or(&self.is));
        let extractor_table_ids: Vec<i64> = self
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<TiKVRegionStatusExtractor>())
            .map(|e| e.get_tables_id().to_vec())
            .unwrap_or_default();

        let mut request_by_table_range = false;
        let mut all_regions_info: Option<tidb_store::driver::helper::PdRegionsInfo> = None;
        if !extractor_table_ids.is_empty() {
            for &table_id in &extractor_table_ids {
                match self
                    .get_regions_info_for_table(&tikv_helper, &domain_is, table_id)
                    .await
                {
                    Ok(regions_info) => {
                        all_regions_info = Some(tidb_store::driver::helper::PdRegionsInfo::merge(
                            all_regions_info,
                            Some(regions_info),
                        ));
                    }
                    Err(err) if ErrTableNotExists.equal(&err) => continue,
                    Err(err) => return Err(err),
                }
            }
            request_by_table_range = true;
        }
        if !request_by_table_range {
            let pd_cli = tikv_helper.try_get_pd_http_client()?;
            all_regions_info = Some(pd_cli.get_regions().await?);
        }
        let Some(all_regions_info) = all_regions_info else {
            return Ok(());
        };

        let table_infos = tikv_helper
            .get_regions_table_info(&all_regions_info, &domain_is, None)
            .await;
        for region in &all_regions_info.regions {
            let region_table_list = table_infos
                .get(&region.id)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            if region_table_list.is_empty() {
                self.set_new_tikv_region_status_col(region, None)?;
            }
            for region_table in region_table_list {
                if !self.has_priv(
                    &region_table.db.name.l,
                    &region_table.table.name.l,
                    mysql::AllPrivMask,
                ) {
                    continue;
                }
                if extractor_table_ids.is_empty() {
                    self.set_new_tikv_region_status_col(region, Some(region_table))?;
                }
                if extractor_table_ids.contains(&region_table.table.id) {
                    self.set_new_tikv_region_status_col(region, Some(region_table))?;
                }
            }
        }
        Ok(())
    }

    /// `memtableRetriever.setDataForTiDBHotRegions` (`infoschema_reader.go:2218-2239`).
    // go: memtableRetriever.setDataForTiDBHotRegions L2 (uses Storage::diag_storage PD HTTP + region lookup via Helper::from_storage, N2)
    async fn set_data_for_tidb_hot_regions(&mut self) -> Result<(), Error> {
        let Some(store) = self
            .store
            .as_ref()
            .filter(|s| s.diag_storage().is_some())
            .cloned()
        else {
            return Err(tidb_base::errors::new(
                "Information about hot region can be gotten only when the storage is TiKV",
            ));
        };
        let tikv_helper = tidb_store::driver::helper::Helper::from_storage(store);
        let read_metrics = tikv_helper
            .scrape_hot_info(
                tidb_store::driver::helper::HOT_READ,
                &self.is,
                Some(&|dbs| tikv_helper.filter_mem_dbs(dbs)),
            )
            .await?;
        self.set_data_for_hot_region_by_metrics(&read_metrics, "read")?;
        let write_metrics = tikv_helper
            .scrape_hot_info(tidb_store::driver::helper::HOT_WRITE, &self.is, None)
            .await?;
        self.set_data_for_hot_region_by_metrics(&write_metrics, "write")?;
        Ok(())
    }

    /// `memtableRetriever.setDataForHotRegionByMetrics` (`infoschema_reader.go:2241-2269`).
    // go: memtableRetriever.setDataForHotRegionByMetrics L1
    fn set_data_for_hot_region_by_metrics(
        &mut self,
        metrics: &[tidb_store::driver::helper::HotTableIndex],
        tp: &str,
    ) -> Result<(), Error> {
        let mut rows = Vec::with_capacity(metrics.len());
        for tbl_index in metrics {
            let mut row = vec![Datum::default(); 10];
            row[0] = new_int_datum(tbl_index.table_id);
            if !tbl_index.index_name.is_empty() {
                row[1] = new_int_datum(tbl_index.index_id);
                row[4] = str_datum(&tbl_index.index_name);
            }
            row[2] = str_datum(&tbl_index.db_name);
            row[3] = str_datum(&tbl_index.table_name);
            row[5] = new_uint_datum(tbl_index.region_id);
            row[6] = str_datum(tp);
            if let Some(m) = &tbl_index.region_metric {
                row[7] = new_int_datum(m.max_hot_degree);
                row[8] = new_int_datum(m.count);
                row[9] = new_uint_datum(m.flow_bytes);
            }
            self.record_memory_consume(&row)?;
            rows.push(row);
        }
        self.rows.extend(rows);
        Ok(())
    }

    /// `memtableRetriever.getRegionsInfoForTable` (`infoschema_reader.go:2120-2144`).
    // go: memtableRetriever.getRegionsInfoForTable L1
    async fn get_regions_info_for_table(
        &self,
        helper: &tidb_store::driver::helper::Helper,
        is: &tidb_infoschema::InfoSchemaV2,
        table_id: i64,
    ) -> Result<tidb_store::driver::helper::PdRegionsInfo, Error> {
        let Some(tbl) = is.table_by_id_checked(Ctx::background(), table_id).await? else {
            return Err(ErrTableNotExists.fast_gen_by_args(go_args![table_id]));
        };
        let Some(pt) = tbl.meta().get_partition_info() else {
            return self
                .get_regions_info_for_single_table(helper, table_id)
                .await;
        };
        let mut all_regions_info: Option<tidb_store::driver::helper::PdRegionsInfo> = None;
        for def in pt.definitions.iter().flatten() {
            let regions_info = self
                .get_regions_info_for_single_table(helper, def.id)
                .await?;
            all_regions_info = Some(tidb_store::driver::helper::PdRegionsInfo::merge(
                all_regions_info,
                Some(regions_info),
            ));
        }
        Ok(all_regions_info.unwrap_or_default())
    }

    /// `memtableRetriever.getRegionsInfoForSingleTable` (`infoschema_reader.go:2146-2169`).
    // go: memtableRetriever.getRegionsInfoForSingleTable L1
    async fn get_regions_info_for_single_table(
        &self,
        helper: &tidb_store::driver::helper::Helper,
        table_id: i64,
    ) -> Result<tidb_store::driver::helper::PdRegionsInfo, Error> {
        let pd_cli = helper.try_get_pd_http_client()?;
        let (sk_raw, ek_raw) = tidb_tablecodec::tablecodec::get_table_handle_key_range(table_id);
        let mut enc_sk = Vec::new();
        tidb_codec::bytes::encode_bytes(&mut enc_sk, &sk_raw);
        let mut enc_ek = Vec::new();
        tidb_codec::bytes::encode_bytes(&mut enc_ek, &ek_raw);
        let s_region = pd_cli.get_region_by_key(&enc_sk).await?;
        let e_region = pd_cli.get_region_by_key(&enc_ek).await?;
        let sk = decode_hex_key(&s_region.start_key)?;
        let ek = decode_hex_key(&e_region.end_key)?;
        pd_cli.get_regions_by_key_range(&sk, &ek, -1).await
    }

    /// `memtableRetriever.setNewTiKVRegionStatusCol` (`infoschema_reader.go:2171-2210`).
    // go: memtableRetriever.setNewTiKVRegionStatusCol L1
    fn set_new_tikv_region_status_col(
        &mut self,
        region: &tidb_store::driver::helper::PdRegionInfo,
        table: Option<&tidb_store::driver::helper::RegionTableInfo>,
    ) -> Result<(), Error> {
        let mut row = vec![Datum::default(); 20];
        row[0] = new_int_datum(region.id);
        row[1] = str_datum(&region.start_key);
        row[2] = str_datum(&region.end_key);
        if let Some(table) = table {
            row[3] = new_int_datum(table.table.id);
            row[4] = str_datum(&table.db.name.o);
            row[5] = str_datum(&table.table.name.o);
            if table.is_index
                && let Some(idx) = &table.index
            {
                row[6] = new_int_datum(1);
                row[7] = new_int_datum(idx.id);
                row[8] = str_datum(&idx.name.o);
            } else {
                row[6] = new_int_datum(0);
            }
            if table.is_partition
                && let Some(part) = &table.partition
            {
                row[9] = new_int_datum(1);
                row[10] = new_int_datum(part.id);
                row[11] = str_datum(&part.name.o);
            } else {
                row[9] = new_int_datum(0);
            }
        } else {
            row[6] = new_int_datum(0);
            row[9] = new_int_datum(0);
        }
        row[12] = new_int_datum(region.epoch.conf_ver);
        row[13] = new_int_datum(region.epoch.version);
        row[14] = new_uint_datum(region.written_bytes);
        row[15] = new_uint_datum(region.read_bytes);
        row[16] = new_int_datum(region.approximate_size);
        row[17] = new_int_datum(region.approximate_keys);
        if let Some(rs) = &region.replication_status {
            row[18] = str_datum(&rs.state);
            row[19] = new_int_datum(rs.state_id);
        }
        self.record_memory_consume(&row)?;
        self.rows.push(row);
        Ok(())
    }

    /// `memtableRetriever.dataForTiDBClusterInfo` (`infoschema_reader.go:1814-1857`).
    // go: memtableRetriever.dataForTiDBClusterInfo L2 (uses Storage::diag_storage + etcd topology captured in build_mem_table, N2)
    async fn data_for_tidb_cluster_info(
        &mut self,
        stmt_ctx: Option<&tidb_sessionctx::stmtctx::StatementContext>,
    ) -> Result<(), Error> {
        let topo = self.cluster_topo.clone().unwrap_or_default();
        let servers = match crate::cluster_info::get_cluster_server_info(
            &topo,
            self.store.as_deref(),
            stmt_ctx,
        )
        .await
        {
            Ok(s) => s,
            Err(err) => {
                self.rows.clear();
                return Err(err);
            }
        };
        let hide = crate::glue::hides_instance_details(
            self.privilege_manager.as_deref(),
            &self.active_roles,
        );
        let mut rows = Vec::with_capacity(servers.len());
        let now_sys = SystemTime::now();
        let now_go = system_time_to_go_time_local(now_sys);
        for server in servers {
            let (start_time_native, uptime_str) = if server.start_timestamp > 0 {
                let start_go = gotime::unix(server.start_timestamp, 0).in_loc(&gotime::local());
                let elapsed_ns = match now_sys.duration_since(
                    UNIX_EPOCH + std::time::Duration::from_secs(server.start_timestamp as u64),
                ) {
                    Ok(d) => i64::try_from(d.as_nanos()).unwrap_or(i64::MAX),
                    Err(e) => {
                        let d = e.duration();
                        -i64::try_from(d.as_nanos()).unwrap_or(i64::MAX)
                    }
                };
                (
                    new_time(from_go_time(&start_go), mysql::TypeDatetime, 0),
                    gotime::duration_string(elapsed_ns),
                )
            } else {
                (
                    new_time(from_go_time(&now_go), mysql::TypeDatetime, 0),
                    String::new(),
                )
            };
            let server_type = if server.server_type == "tiflash" && server.engine_role == "write" {
                crate::cluster_info::TIFLASH_WRITE
            } else {
                server.server_type.as_str()
            };
            let mut row = vec![
                str_datum(server_type),
                str_datum(&server.address),
                str_datum(&server.status_addr),
                str_datum(&server.version),
                str_datum(&server.git_hash),
                new_time_datum(start_time_native),
                str_datum(&uptime_str),
                new_int_datum(server.server_id as i64),
            ];
            if hide {
                // INSTANCE becomes the server ID; STATUS_ADDRESS, START_TIME, UPTIME are NULL.
                row[1] = str_datum(&server.server_id.to_string());
                for i in [2, 5, 6] {
                    row[i] = Datum::default();
                }
            }
            self.record_memory_consume(&row)?;
            rows.push(row);
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataForAnalyzeStatus` (`infoschema_reader.go:2682-2685`).
    // go: memtableRetriever.setDataForAnalyzeStatus L2 (rows fetched via SessionContext::fetch_analyze_jobs in build_mem_table, N2)
    async fn set_data_for_analyze_status(&mut self) -> Result<(), Error> {
        let rows = data_for_analyze_status_helper(self).await?;
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataForAttributes` (`infoschema_reader.go:3685-3777`).
    // go: memtableRetriever.setDataForAttributes L2 (fetches PD region-label rules via Helper::try_get_pd_http_client, N2)
    async fn set_data_for_attributes(&mut self) -> Result<(), Error> {
        let rules = get_all_label_rules(self.store.as_ref()).await?;

        let mut rows = Vec::with_capacity(rules.len());
        for rule in rules {
            let (db_name, table_name, partition_name) = match check_rule(&rule) {
                Ok(parts) => parts,
                Err(err) => {
                    tidb_base::log_warn!(
                        "check table-rule failed",
                        "ID" => &rule.id,
                        "error" => &err,
                    );
                    continue;
                }
            };
            let table_id = match decode_table_id_from_rule(&rule) {
                Ok(id) => id,
                Err(err) => {
                    tidb_base::log_warn!(
                        "decode table ID from rule failed",
                        "ID" => &rule.id,
                        "error" => &err,
                    );
                    continue;
                }
            };
            if table_or_partition_not_exist(
                &db_name,
                &table_name,
                &partition_name,
                &self.is,
                table_id,
            )
            .await?
            {
                continue;
            }
            if table_name.is_empty()
                || db_name.is_empty()
                || !self.has_priv(
                    &db_name.to_ascii_lowercase(),
                    &table_name.to_ascii_lowercase(),
                    mysql::SelectPriv,
                )
            {
                continue;
            }
            let labels = restore_region_labels(&rule.labels);
            let mut ranges = Vec::new();
            for item in rule.data.as_deref().unwrap_or(&[]) {
                if item.is_object {
                    let start_key = item.start_key.as_deref().unwrap_or("%!s(<nil>)");
                    let end_key = item.end_key.as_deref().unwrap_or("%!s(<nil>)");
                    ranges.push(format!("[{start_key}, {end_key}]"));
                }
            }
            let kr = ranges.join(", ");
            let row = vec![
                str_datum(&rule.id),
                str_datum(&rule.rule_type),
                str_datum(&labels),
                str_datum(&kr),
            ];
            self.record_memory_consume(&row)?;
            rows.push(row);
        }
        self.rows = rows;
        Ok(())
    }

    /// `memtableRetriever.setDataFromResourceGroups` (`infoschema_reader.go:3855-3970`).
    // go: memtableRetriever.setDataFromResourceGroups L2 (fetches PD resource groups via Storage::diag_storage::list_resource_groups, N2)
    async fn set_data_from_resource_groups(&mut self) -> Result<(), Error> {
        const BURSTABLE_STR: &str = "YES";
        const BURST_DISABLE_STR: &str = "NO";
        const UNLIMITED_FILL_RATE: &str = "UNLIMITED";
        // Matches kvproto resource_manager.GroupMode_RUMode = 1.
        const RM_GROUP_MODE_RU_MODE: i32 = 1;

        let Some(diag) = self.store.as_ref().and_then(|s| s.diag_storage()) else {
            return Err(tidb_base::errors::new(
                "failed to access resource group manager, error message is resource group client is not initialized",
            ));
        };
        let resource_groups = diag.list_resource_groups().await.map_err(|err| {
            tidb_base::errors::new(format!(
                "failed to access resource group manager, error message is {}",
                String::from_utf8_lossy(&err.error())
            ))
        })?;

        let mut rows = Vec::with_capacity(resource_groups.len());
        for group in resource_groups {
            let mut burstable = BURST_DISABLE_STR;
            let priority = tidb_parser::model::priority_value_to_name(group.priority as u64);
            let fillrate = if group.fill_rate == i32::MAX as u64 {
                UNLIMITED_FILL_RATE.to_owned()
            } else {
                group.fill_rate.to_string()
            };

            let mut limit_builder = String::new();
            if let Some(setting) = &group.runaway_settings {
                let Some(rule) = &setting.rule else {
                    return Err(tidb_base::errors::new(
                        "unexpected runaway config in resource group",
                    ));
                };
                let mut first_param = true;
                if rule.exec_elapsed_time_ms > 0 {
                    let dur =
                        (rule.exec_elapsed_time_ms as i64).saturating_mul(gotime::MILLISECOND);
                    limit_builder
                        .push_str(&format!("EXEC_ELAPSED='{}'", gotime::duration_string(dur)));
                    first_param = false;
                }
                if rule.processed_keys > 0 {
                    if !first_param {
                        limit_builder.push_str(", ");
                    }
                    limit_builder.push_str(&format!("PROCESSED_KEYS={}", rule.processed_keys));
                    first_param = false;
                }
                if rule.request_unit > 0 {
                    if !first_param {
                        limit_builder.push_str(", ");
                    }
                    limit_builder.push_str(&format!("RU={}", rule.request_unit));
                }
                let action_type = tidb_parser::model::RunawayActionType(setting.action);
                match action_type {
                    tidb_parser::model::RunawayActionDryRun
                    | tidb_parser::model::RunawayActionCooldown
                    | tidb_parser::model::RunawayActionKill => {
                        limit_builder.push_str(&format!(", ACTION={}", action_type.to_string()));
                    }
                    tidb_parser::model::RunawayActionSwitchGroup => {
                        limit_builder.push_str(&format!(
                            ", ACTION={}({})",
                            action_type.to_string(),
                            setting.switch_group_name
                        ));
                    }
                    _ => {}
                }
                if let Some(watch) = &setting.watch {
                    let watch_str = tidb_parser::model::RunawayWatchType(watch.tp).to_string();
                    if watch.lasting_duration_ms > 0 {
                        let dur = watch
                            .lasting_duration_ms
                            .saturating_mul(gotime::MILLISECOND);
                        limit_builder.push_str(&format!(
                            ", WATCH={watch_str} DURATION='{}'",
                            gotime::duration_string(dur)
                        ));
                    } else {
                        limit_builder.push_str(&format!(", WATCH={watch_str} DURATION=UNLIMITED"));
                    }
                }
            }

            let mut bg_builder = String::new();
            if let Some(setting) = &group.background_settings {
                let mut first = true;
                if !setting.job_types.is_empty() {
                    bg_builder.push_str(&format!("TASK_TYPES='{}'", setting.job_types.join(",")));
                    first = false;
                }
                if setting.utilization_limit > 0 {
                    if !first {
                        bg_builder.push_str(", ");
                    }
                    bg_builder
                        .push_str(&format!("UTILIZATION_LIMIT={}", setting.utilization_limit));
                }
            }

            let row = if group.mode == RM_GROUP_MODE_RU_MODE {
                if group.burst_limit < 0 {
                    burstable = BURSTABLE_STR;
                }
                vec![
                    str_datum(&group.name),
                    str_datum(&fillrate),
                    str_datum(priority),
                    str_datum(burstable),
                    if limit_builder.is_empty() {
                        Datum::default()
                    } else {
                        str_datum(&limit_builder)
                    },
                    if bg_builder.is_empty() {
                        Datum::default()
                    } else {
                        str_datum(&bg_builder)
                    },
                ]
            } else {
                vec![
                    str_datum(&group.name),
                    Datum::default(),
                    Datum::default(),
                    Datum::default(),
                    Datum::default(),
                    Datum::default(),
                ]
            };
            self.record_memory_consume(&row)?;
            rows.push(row);
        }
        self.rows = rows;
        Ok(())
    }

    /// Prepends the local `INSTANCE` (`IP:StatusPort`) column to `self.rows`.
    // glue: calls infoschema.AppendHostInfoToRows with captured GetInstanceAddr
    fn append_host_info(&mut self) -> Result<(), Error> {
        let addr = self
            .instance_addr
            .as_deref()
            .ok_or_else(|| tidb_base::errors::new("info syncer is not initialized"))?;
        let rows = std::mem::take(&mut self.rows);
        self.rows = append_host_info_to_rows(addr, rows);
        Ok(())
    }

    /// `memtableRetriever.setDataForClusterProcessList` (`infoschema_reader.go:1888-1896`).
    // go: memtableRetriever.setDataForClusterProcessList L1
    fn set_data_for_cluster_process_list(&mut self) -> Result<(), Error> {
        self.set_data_for_process_list()?;
        self.append_host_info()
    }

    /// `memtableRetriever.setDataForClusterTrxSummary` (`infoschema_reader.go:2923-2934`).
    // go: memtableRetriever.setDataForClusterTrxSummary L1
    fn set_data_for_cluster_trx_summary(&mut self) -> Result<(), Error> {
        self.set_data_for_trx_summary()?;
        self.append_host_info()
    }

    /// `memtableRetriever.setDataForClusterMemoryUsage` (`infoschema_reader.go:2966-2977`).
    // go: memtableRetriever.setDataForClusterMemoryUsage L1
    fn set_data_for_cluster_memory_usage(&mut self) -> Result<(), Error> {
        self.set_data_for_memory_usage()?;
        self.append_host_info()
    }

    /// `memtableRetriever.setDataForClusterMemoryUsageOpsHistory` (`infoschema_reader.go:2987-2998`).
    // go: memtableRetriever.setDataForClusterMemoryUsageOpsHistory L1
    fn set_data_for_cluster_memory_usage_ops_history(&mut self) -> Result<(), Error> {
        self.set_data_for_memory_usage_ops_history()?;
        self.append_host_info()
    }

    // go-exception: X memtableRetriever.setDataFromIndexUsage (pkg/statistics/handle/usage/indexusage is permanently X; TIDB_INDEX_USAGE remains blocked before open() pending owner decision in specs/D12.13-infoschema-reader/runtime-local-diag-spec.md §5.2)
    // go-exception: X memtableRetriever.setDataFromClusterIndexUsage (pkg/statistics/handle/usage/indexusage is permanently X; CLUSTER_TIDB_INDEX_USAGE remains blocked before open() per specs/D12.13-infoschema-reader/cluster-storage-diag-spec.md §6.2)
    // go-exception: DEF.MPP memtableRetriever.dataForTableTiFlashReplica (TIFLASH_REPLICA routes via ClusterTableCopDestination::DDLOwner to the Go DDL owner; local dataForTableTiFlashReplica depends on DEF.MPP tiflash_manager.go, see specs/D12.13-infoschema-reader/cluster-storage-diag-spec.md §4.3)
}

/// `dataForAnalyzeStatusHelper` (`pkg/executor/infoschema_reader.go:2522-2611`).
///
/// Formats analyze jobs scanned at a fresh TSO from `mysql.analyze_jobs`, applying per-table
/// `AllPrivMask` checks, UTC-to-session-timezone `DATETIME(0)` conversion, and running-job
/// remaining duration / progress / estimated row count computation.
// go: dataForAnalyzeStatusHelper L2 (reads pre-scanned mysql.analyze_jobs entries instead of ExecRestrictedSQL, N2)
async fn data_for_analyze_status_helper(
    e: &mut MemTableRetriever,
) -> Result<Vec<Vec<Datum>>, Error> {
    const ANALYZE_RUNNING: &str = "running";

    let jobs = e.analyze_jobs.take().unwrap_or_default();
    let mut rows = Vec::with_capacity(jobs.len());
    for job in jobs {
        if !e.has_priv(
            &job.table_schema.to_ascii_lowercase(),
            &job.table_name.to_ascii_lowercase(),
            mysql::AllPrivMask,
        ) {
            continue;
        }
        let start_time_datum = match &job.start_time_utc {
            Some(t) => new_time_datum(new_time(
                from_go_time(&t.in_loc(&e.time_zone)),
                mysql::TypeDatetime,
                0,
            )),
            None => Datum::default(),
        };
        let end_time_datum = match &job.end_time_utc {
            Some(t) => new_time_datum(new_time(
                from_go_time(&t.in_loc(&e.time_zone)),
                mysql::TypeDatetime,
                0,
            )),
            None => Datum::default(),
        };
        let fail_reason_datum = match &job.fail_reason {
            Some(reason) => str_datum(reason),
            None => Datum::default(),
        };
        let proc_id_datum = match job.process_id {
            Some(pid) => new_uint_datum(pid),
            None => Datum::default(),
        };

        let mut remain_duration_datum = Datum::default();
        let mut progress_datum = Datum::default();
        let mut estimated_row_cnt_datum = Datum::default();
        if job.state == ANALYZE_RUNNING && !job.job_info.starts_with("merge global stats") {
            let Some(start_utc) = job.start_time_utc.as_ref() else {
                return Err(tidb_base::errors::new("invalid start time"));
            };
            let (remaining_duration, progress, estimated_row_cnt, remain_err) =
                get_remain_duration_for_analyze_status_helper(
                    e,
                    Some(start_utc),
                    &job.table_schema,
                    &job.table_name,
                    &job.partition_name,
                    job.processed_rows,
                )
                .await;
            if let Some(err) = remain_err {
                tidb_base::log_warn!(
                    "get remaining duration failed",
                    "error" => &err,
                );
            }
            if let Some(rem) = remaining_duration {
                remain_duration_datum =
                    str_datum(&tidb_execdetails::execdetails::format_duration(rem));
            }
            progress_datum = tidb_types::datum::new_float64_datum(progress);
            estimated_row_cnt_datum = new_int_datum(estimated_row_cnt as i64);
        }

        let row = vec![
            str_datum(&job.table_schema),
            str_datum(&job.table_name),
            str_datum(&job.partition_name),
            str_datum(&job.job_info),
            new_int_datum(job.processed_rows),
            start_time_datum,
            end_time_datum,
            str_datum(&job.state),
            fail_reason_datum,
            str_datum(&job.instance),
            proc_id_datum,
            remain_duration_datum,
            progress_datum,
            estimated_row_cnt_datum,
        ];
        e.record_memory_consume(&row)?;
        rows.push(row);
    }
    Ok(rows)
}

/// Computes `SHOW ANALYZE STATUS` rows by reusing [`data_for_analyze_status_helper`] (`D12.12 SHOW6b`).
// glue: shared helper calling data_for_analyze_status_helper for ShowExec.fetchShowAnalyzeStatus
pub(crate) async fn compute_analyze_status_rows(
    analyze_jobs: Vec<AnalyzeJobEntry>,
    is: InfoSchemaRef,
    privilege_manager: Option<Arc<dyn PrivilegeManager>>,
    active_roles: Vec<RoleIdentity>,
    stats_handle: Option<Arc<StatsHandle>>,
    time_zone: Arc<Location>,
    store: Option<Arc<dyn tidb_kv::kv::Storage>>,
) -> Result<Vec<Vec<Datum>>, Error> {
    let dummy_tbl = TableInfo {
        name: CIStr::new(TableAnalyzeStatus),
        ..Default::default()
    };
    let mut retriever = MemTableRetriever::new(
        Arc::new(dummy_tbl),
        Vec::new(),
        None,
        is,
        privilege_manager,
        active_roles,
        stats_handle,
        time_zone,
        None,
        false,
        None,
    )
    .with_storage(store, None)
    .with_analyze_jobs(Some(analyze_jobs));
    data_for_analyze_status_helper(&mut retriever).await
}

/// Computes `SHOW TABLE STATUS` rows for `db_name` by reusing [`MemTableRetriever::set_data_from_one_table`]
/// (`D12.12 SHOW6b`), projecting the 18 `SHOW TABLE STATUS` columns with `IFNULL(checksum, '')`
/// and sorting by `table_name` (`ORDER BY table_name` under `utf8mb4_bin`).
// glue: shared helper projecting INFORMATION_SCHEMA.TABLES rows for ShowExec.fetchShowTableStatus
pub(crate) async fn compute_table_status_rows(
    is: InfoSchemaRef,
    db_name: &CIStr,
    privilege_manager: Option<Arc<dyn PrivilegeManager>>,
    active_roles: Vec<RoleIdentity>,
    stats_handle: Option<Arc<StatsHandle>>,
    time_zone: Arc<Location>,
) -> Result<Vec<Vec<Datum>>, Error> {
    let schema = is
        .schema_by_name(db_name)
        .map(|d| d.name.clone())
        .unwrap_or_else(|| db_name.clone());
    let tables = is
        .schema_table_infos(Ctx::background(), &schema)
        .await?
        .unwrap_or_default();
    let dummy_tbl = TableInfo {
        name: CIStr::new(TableTables),
        ..Default::default()
    };
    // Pass the stats-backed TABLES columns so `update_stats_cache_if_need` refreshes
    // row/length counts even when the stats cache is cold right after startup (Go runs
    // `SELECT table_rows, avg_row_length, data_length, index_length, ... FROM
    // information_schema.tables`, `pkg/executor/show.go:656-662`).
    let stats_cols: Vec<Arc<tidb_model::ColumnInfo>> = [
        "TABLE_ROWS",
        "AVG_ROW_LENGTH",
        "DATA_LENGTH",
        "INDEX_LENGTH",
    ]
    .into_iter()
    .map(|name| {
        Arc::new(tidb_model::ColumnInfo {
            name: CIStr::new(name),
            ..Default::default()
        })
    })
    .collect();
    let retriever = MemTableRetriever::new(
        Arc::new(dummy_tbl),
        stats_cols,
        None,
        is,
        privilege_manager,
        active_roles,
        stats_handle,
        time_zone,
        None,
        false,
        None,
    );
    retriever.update_stats_cache_if_need(&tables).await;
    let mut raw_rows = Vec::with_capacity(tables.len());
    for tbl in &tables {
        retriever.set_data_from_one_table(&schema, tbl, &mut raw_rows);
    }
    let mut out = Vec::with_capacity(raw_rows.len());
    for mut row in raw_rows {
        if row.len() < 21 {
            continue;
        }
        let checksum = if row[18].is_null() {
            str_datum("")
        } else {
            std::mem::take(&mut row[18])
        };
        out.push(vec![
            std::mem::take(&mut row[2]),  // table_name
            std::mem::take(&mut row[4]),  // engine
            std::mem::take(&mut row[5]),  // version
            std::mem::take(&mut row[6]),  // row_format
            std::mem::take(&mut row[7]),  // table_rows
            std::mem::take(&mut row[8]),  // avg_row_length
            std::mem::take(&mut row[9]),  // data_length
            std::mem::take(&mut row[10]), // max_data_length
            std::mem::take(&mut row[11]), // index_length
            std::mem::take(&mut row[12]), // data_free
            std::mem::take(&mut row[13]), // auto_increment
            std::mem::take(&mut row[14]), // create_time
            std::mem::take(&mut row[15]), // update_time
            std::mem::take(&mut row[16]), // check_time
            std::mem::take(&mut row[17]), // table_collation
            checksum,                     // IFNULL(checksum, '')
            std::mem::take(&mut row[19]), // create_options
            std::mem::take(&mut row[20]), // table_comment
        ]);
    }
    // `information_schema.tables.table_name` uses `utf8mb4_bin` collation.
    out.sort_by(|a, b| a[0].get_bytes().cmp(b[0].get_bytes()));
    Ok(out)
}

/// `getRemainDurationForAnalyzeStatusHelper` (`pkg/executor/infoschema_reader.go:2613-2656`).
// go: getRemainDurationForAnalyzeStatusHelper L2 (direct PD region-stats + KV record count fallback replacing internal COUNT(*), N2)
async fn get_remain_duration_for_analyze_status_helper(
    e: &MemTableRetriever,
    start_time_utc: Option<&gotime::Time>,
    db_name: &str,
    table_name: &str,
    partition_name: &str,
    processed_rows: i64,
) -> (Option<gotime::Duration>, f64, f64, Option<Error>) {
    let mut remaining_duration: gotime::Duration = 0;
    let mut percentage = 0.0f64;
    let mut total_cnt = 0.0f64;
    if let Some(start_utc) = start_time_utc {
        let duration = gotime::now().sub(start_utc);
        let tb = match e
            .is
            .table_by_name(
                Ctx::background(),
                &CIStr::new(db_name),
                &CIStr::new(table_name),
            )
            .await
        {
            Ok(tb) => tb,
            Err(err) => return (None, percentage, total_cnt, Some(err)),
        };
        let mut tid = 0i64;
        let mut physical_ids = Vec::new();
        if let Some(stats_handle) = &e.stats_handle {
            let meta = tb.meta();
            let stats_tbl = if !partition_name.is_empty() {
                if let Some(pt) = meta.get_partition_info() {
                    tid = pt.get_partition_id_by_name(partition_name);
                }
                if tid > 0 {
                    physical_ids.push(tid);
                }
                stats_handle.get_physical_table_stats(tid, meta)
            } else {
                tid = meta.id;
                if let Some(pt) = meta.get_partition_info()
                    && let Some(defs) = &pt.definitions
                    && !defs.is_empty()
                {
                    physical_ids.extend(defs.iter().map(|d| d.id));
                } else {
                    physical_ids.push(tid);
                }
                stats_handle.get_physical_table_stats(tid, meta)
            };
            if stats_tbl.realtime_count != 0 {
                total_cnt = stats_tbl.realtime_count as f64;
            }
        }
        if (tid > 0 && total_cnt == 0.0) || (processed_rows as f64) > total_cnt {
            total_cnt = get_approximate_table_count_from_storage(
                e.store.as_ref(),
                tid,
                db_name,
                table_name,
                partition_name,
                &physical_ids,
            )
            .await;
        }
        (remaining_duration, percentage) =
            cal_remain_info_for_analyze_status(total_cnt as i64, processed_rows, duration);
    }
    (Some(remaining_duration), percentage, total_cnt, None)
}

/// `calRemainInfoForAnalyzeStatus` (`pkg/executor/infoschema_reader.go:2658-2679`).
// go: calRemainInfoForAnalyzeStatus L1
fn cal_remain_info_for_analyze_status(
    total_cnt: i64,
    processed_rows: i64,
    duration: gotime::Duration,
) -> (gotime::Duration, f64) {
    if total_cnt == 0 {
        return (0, 100.0);
    }
    let remain_line = total_cnt - processed_rows;
    let processed = if processed_rows == 0 {
        1
    } else {
        processed_rows
    };
    let dur = if duration == 0 {
        gotime::SECOND
    } else {
        duration
    };
    let dur_secs = (dur as f64) / (gotime::SECOND as f64);
    let i = (remain_line as f64) * dur_secs / (processed as f64);
    let percentage = (processed as f64) / (total_cnt as f64);
    ((i as i64).saturating_mul(gotime::SECOND), percentage)
}

/// 30-second TTL matching Go `pdhelper.defaultPDHelper` (`pkg/executor/internal/pdhelper/pd.go:45-49`).
const APPROX_TABLE_COUNT_TTL: std::time::Duration = std::time::Duration::from_secs(30);
/// 1 MiB-entry capacity matching Go `ttlcache.WithCapacity(1024*1024)` (`pd.go:48`).
const APPROX_TABLE_COUNT_CAP: usize = 1024 * 1024;

/// Process-global TTL cache for [`get_approximate_table_count_from_storage`], mirroring Go
/// `pdhelper.GlobalPDHelper` (`pkg/executor/internal/pdhelper/pd.go:34-85`).
struct ApproximateTableCountCache {
    ttl: std::time::Duration,
    cap: usize,
    entries: parking_lot::Mutex<HashMap<String, (f64, std::time::Instant)>>,
}

impl ApproximateTableCountCache {
    fn new(ttl: std::time::Duration, cap: usize) -> Self {
        Self {
            ttl,
            cap,
            entries: parking_lot::Mutex::new(HashMap::new()),
        }
    }

    fn get_at(&self, key: &str, now: std::time::Instant) -> Option<f64> {
        let mut map = self.entries.lock();
        if let Some(&(val, expires_at)) = map.get(key) {
            if now < expires_at {
                return Some(val);
            }
            map.remove(key);
        }
        None
    }

    fn set_at(&self, key: String, val: f64, now: std::time::Instant) {
        let mut map = self.entries.lock();
        if map.len() >= self.cap && !map.contains_key(&key) {
            map.retain(|_, (_, exp)| now < *exp);
            if map.len() >= self.cap
                && let Some(oldest_key) = map
                    .iter()
                    .min_by_key(|(_, (_, exp))| *exp)
                    .map(|(k, _)| k.clone())
            {
                map.remove(&oldest_key);
            }
        }
        map.insert(key, (val, now + self.ttl));
    }
}

// go: pkg/executor/internal/pdhelper/pd.go defaultPDHelper L2 (30s TTL / 1MiB-entry cache with lazy expiry on lookup/insert instead of jellydator/ttlcache background goroutine)
fn default_pd_helper() -> ApproximateTableCountCache {
    ApproximateTableCountCache::new(APPROX_TABLE_COUNT_TTL, APPROX_TABLE_COUNT_CAP)
}

static APPROX_TABLE_COUNT_CACHE: std::sync::LazyLock<ApproximateTableCountCache> =
    std::sync::LazyLock::new(default_pd_helper);

/// Starts the approximate table count helper (Go `PDHelper.Start`).
///
/// No-op in Rust: `ApproximateTableCountCache` evicts expired entries lazily on lookup and on
/// capacity insertion, so no background eviction goroutine is needed.
// go: pkg/executor/internal/pdhelper/pd.go PDHelper.Start L2 (no-op: ApproximateTableCountCache uses lazy TTL expiry on lookup/insert instead of a background eviction goroutine)
pub(crate) fn pd_helper_start() {}

/// Stops the approximate table count helper (Go `PDHelper.Stop`).
///
/// No-op in Rust: `ApproximateTableCountCache` uses lazy TTL expiry with no background goroutine.
// go: pkg/executor/internal/pdhelper/pd.go PDHelper.Stop L2 (no-op: ApproximateTableCountCache uses lazy TTL expiry on lookup/insert instead of a background eviction goroutine)
pub(crate) fn pd_helper_stop() {}

/// Fetches all PD region-label rules for `INFORMATION_SCHEMA.ATTRIBUTES`
/// (`pkg/domain/infosync/label_manager.go` `PDLabelManager.GetAllLabelRules`).
// go: pkg/domain/infosync/label_manager.go PDLabelManager.GetAllLabelRules L2 (fetches PD region-label rules via Helper::try_get_pd_http_client, N2)
async fn get_all_label_rules(
    store: Option<&Arc<dyn tidb_kv::kv::Storage>>,
) -> Result<Vec<tidb_store::driver::helper::PdLabelRule>, Error> {
    let Some(store) = store.filter(|s| s.diag_storage().is_some()).cloned() else {
        return Err(tidb_base::errors::new(
            "get the label rules failed: pd http client is not initialized",
        ));
    };
    let tikv_helper = tidb_store::driver::helper::Helper::from_storage(store);
    let pd_cli = tikv_helper
        .try_get_pd_http_client()
        .map_err(|err| tidb_base::errors::annotate(err, "get the label rules failed"))?;
    pd_cli
        .get_all_region_label_rules()
        .await
        .map_err(|err| tidb_base::errors::annotate(err, "get the label rules failed"))
}

/// Exact cache key format of Go `pdhelper.approximateTableCountKey` (`pd.go:69-71`).
// go: pkg/executor/internal/pdhelper/pd.go approximateTableCountKey L1
fn approximate_table_count_key(
    tid: i64,
    db_name: &str,
    table_name: &str,
    partition_name: &str,
) -> String {
    format!("{tid}_{db_name}_{table_name}_{partition_name}")
}

/// Cached approximate table count matching Go `PDHelper.GetApproximateTableCountFromStorage`
/// (`pkg/executor/internal/pdhelper/pd.go:74-85`): 30 s process-global TTL keyed by
/// `tid_db_table_partition`, caching both successes and failure `0.0` results.
// go: pkg/executor/internal/pdhelper/pd.go PDHelper.GetApproximateTableCountFromStorage L2 (30s process-global TTL cache over direct PD region-stats + KV record count fallback replacing internal COUNT(*), N2)
async fn get_approximate_table_count_from_storage(
    store: Option<&Arc<dyn tidb_kv::kv::Storage>>,
    tid: i64,
    db_name: &str,
    table_name: &str,
    partition_name: &str,
    physical_ids: &[i64],
) -> f64 {
    get_approximate_table_count_with_cache(
        &APPROX_TABLE_COUNT_CACHE,
        std::time::Instant::now(),
        store,
        tid,
        db_name,
        table_name,
        partition_name,
        physical_ids,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn get_approximate_table_count_with_cache(
    cache: &ApproximateTableCountCache,
    now: std::time::Instant,
    store: Option<&Arc<dyn tidb_kv::kv::Storage>>,
    tid: i64,
    db_name: &str,
    table_name: &str,
    partition_name: &str,
    physical_ids: &[i64],
) -> f64 {
    let key = approximate_table_count_key(tid, db_name, table_name, partition_name);
    if let Some(cached) = cache.get_at(&key, now) {
        return cached;
    }
    let result = compute_approximate_table_count_from_storage(store, tid, physical_ids).await;
    cache.set_at(key, result, now);
    result
}

/// Approximates table row count from PD region stats (when `region_count > 2`) or by scanning
/// record keys across `physical_ids` on a fresh TSO snapshot for small tables (`<= 2` regions),
/// matching Go `pdhelper.getApproximateTableCountFromStorage` (`pd.go:87-128`) without internal SQL.
// go: pkg/executor/internal/pdhelper/pd.go getApproximateTableCountFromStorage L2 (uses PD region-stats + direct KV snapshot record scan for <=2 regions instead of internal COUNT(*), N2; failpoint not ported)
async fn compute_approximate_table_count_from_storage(
    store: Option<&Arc<dyn tidb_kv::kv::Storage>>,
    tid: i64,
    physical_ids: &[i64],
) -> f64 {
    let Some(store) = store.filter(|s| s.diag_storage().is_some()) else {
        return 0.0;
    };
    let helper = tidb_store::driver::helper::Helper::from_storage(Arc::clone(store));
    let Ok(region_stats) = helper.get_pd_region_stats(tid, true).await else {
        return 0.0;
    };
    if region_stats.count > 2 {
        return region_stats.storage_keys as f64;
    }
    let Ok(ver) = store
        .current_version(tidb_kv::txn_scope_var::GlobalTxnScope)
        .await
    else {
        return 0.0;
    };
    let snap = store.get_snapshot(ver);
    let ids = if physical_ids.is_empty() {
        std::slice::from_ref(&tid)
    } else {
        physical_ids
    };
    let mut count = 0u64;
    let mut steps = 0usize;
    for &pid in ids {
        if pid <= 0 {
            continue;
        }
        let start = tidb_tablecodec::tablecodec::gen_table_record_prefix(pid);
        let end = start.prefix_next();
        let Ok(mut it) = snap.iter(&start, &end).await else {
            return 0.0;
        };
        while it.valid() {
            if tidb_tablecodec::tablecodec::is_record_key(&it.key().0) {
                count += 1;
            }
            if it.next().await.is_err() {
                it.close();
                return 0.0;
            }
            steps += 1;
            if steps.is_multiple_of(256) {
                tokio::task::yield_now().await;
            }
        }
        it.close();
    }
    count as f64
}

/// `checkRule` (`pkg/executor/infoschema_reader.go:4094-4118`).
// go: checkRule L1
fn check_rule(
    rule: &tidb_store::driver::helper::PdLabelRule,
) -> Result<(String, String, String), Error> {
    let s: Vec<&str> = rule.id.split('/').collect();
    if s.len() < 3 {
        return Err(tidb_base::errors::new(format!(
            "invalid label rule ID: {}",
            rule.id
        )));
    }
    if rule.rule_type.is_empty() {
        return Err(tidb_base::errors::new("empty label rule type"));
    }
    if rule.labels.is_empty() {
        return Err(tidb_base::errors::new("the label rule has no label"));
    }
    if rule.data.is_none() {
        return Err(tidb_base::errors::new("the label rule has no data"));
    }
    let db_name = s[1].to_owned();
    let table_name = s[2].to_owned();
    let partition_name = if s.len() > 3 {
        s[3].to_owned()
    } else {
        String::new()
    };
    Ok((db_name, table_name, partition_name))
}

/// `decodeTableIDFromRule` (`pkg/executor/infoschema_reader.go:4120-4147`).
// go: decodeTableIDFromRule L1
fn decode_table_id_from_rule(rule: &tidb_store::driver::helper::PdLabelRule) -> Result<i64, Error> {
    let datas = rule
        .data
        .as_deref()
        .ok_or_else(|| tidb_base::errors::new(format!("there is no data in rule {}", rule.id)))?;
    if datas.is_empty() {
        return Err(tidb_base::errors::new(format!(
            "there is no data in rule {}",
            rule.id
        )));
    }
    let data = &datas[0];
    if !data.is_object {
        return Err(tidb_base::errors::new(format!(
            "get the label rules {} failed",
            rule.id
        )));
    }
    let start_key_str = data.start_key.as_deref().unwrap_or("%!s(<nil>)");
    let mut key = decode_hex_key(start_key_str).map_err(|_| {
        tidb_base::errors::new(format!(
            "decode key from start_key {start_key_str} in rule {} failed",
            rule.id
        ))
    })?;
    if let Ok((_, bs)) = tidb_codec::bytes::decode_bytes(&key, None) {
        key = bs;
    }
    let table_id = tidb_tablecodec::tablecodec::decode_table_id(&key);
    if table_id == 0 {
        return Err(tidb_base::errors::new(format!(
            "decode tableID from key {} in rule {} failed",
            String::from_utf8_lossy(&key),
            rule.id
        )));
    }
    Ok(table_id)
}

/// `tableOrPartitionNotExist` (`pkg/executor/infoschema_reader.go:4149-4165`).
// go: tableOrPartitionNotExist L1
async fn table_or_partition_not_exist(
    db_name: &str,
    table_name: &str,
    partition_name: &str,
    is: &InfoSchemaRef,
    table_id: i64,
) -> Result<bool, Error> {
    if partition_name.is_empty() {
        match is
            .table_by_name(
                Ctx::background(),
                &CIStr::new(db_name),
                &CIStr::new(table_name),
            )
            .await
        {
            Ok(cur_table) => Ok(cur_table.meta().id != table_id),
            Err(err) if tidb_infoschema::error::ErrTableNotExists.equal(&err) => Ok(true),
            Err(err) if tidb_base::incompatible_metadata::is_incompatible_metadata(&err) => {
                Err(err)
            }
            Err(_) => Ok(true),
        }
    } else {
        let (_, _, part_info) = is.find_table_by_partition_id_checked(table_id).await?;
        Ok(part_info.is_none())
    }
}

/// Formats PD region labels into the `ATTRIBUTES` string matching Go `label.RestoreRegionLabels`
/// (`pkg/ddl/label/attributes.go:100-117`).
// glue: Go pkg/ddl/label.RestoreRegionLabels
fn restore_region_labels(labels: &[tidb_store::driver::helper::PdRegionLabel]) -> String {
    let mut sb = String::new();
    for (i, label) in labels.iter().enumerate() {
        if matches!(label.key.as_str(), "db" | "table" | "partition") {
            continue;
        }
        if i > 0 {
            sb.push(',');
        }
        sb.push('"');
        sb.push_str(&label.key);
        sb.push('=');
        sb.push_str(&label.value);
        sb.push('"');
    }
    sb
}

/// Parses an RFC 3339 timestamp string from PD HTTP JSON into a MySQL `DATETIME(0)` matching
/// Go's `json.Unmarshal` into `time.Time` followed by `types.NewTime(types.FromGoTime(t), TypeDatetime, DefaultFsp)`.
// glue: PD HTTP RFC3339 timestamp -> MySQL DATETIME(0) converter for dataForTiKVStoreStatus
fn parse_pd_rfc3339_datetime(raw: &str) -> Result<tidb_types::time::Time, Error> {
    let go_t = if raw.is_empty() {
        gotime::Time::default()
    } else {
        gotime::Time::parse_strict_rfc3339(raw)
            .map_err(|e| tidb_base::errors::new(format!("invalid PD timestamp '{raw}': {e}")))?
    };
    Ok(tidb_types::time::new_time(
        tidb_types::time::from_go_time(&go_t),
        mysql::TypeDatetime,
        0,
    ))
}

/// Decodes a hexadecimal region key string from PD HTTP JSON (matching Go `hex.DecodeString`).
// glue: hex.DecodeString helper for getRegionsInfoForSingleTable
fn decode_hex_key(s: &str) -> Result<Vec<u8>, Error> {
    let bytes = s.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return Err(tidb_base::errors::new(format!(
            "encoding/hex: odd length hex string: {s}"
        )));
    }
    let hex_val = |b: u8| -> Result<u8, Error> {
        match b {
            b'0'..=b'9' => Ok(b - b'0'),
            b'a'..=b'f' => Ok(b - b'a' + 10),
            b'A'..=b'F' => Ok(b - b'A' + 10),
            _ => Err(tidb_base::errors::new(format!(
                "encoding/hex: invalid byte: {:#x}",
                b
            ))),
        }
    };
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.as_chunks::<2>().0 {
        out.push((hex_val(pair[0])? << 4) | hex_val(pair[1])?);
    }
    Ok(out)
}

/// Formats a label map into Go's `stringutil.BuildStringFromLabels` sorted `k1=v1,k2=v2` form
/// (empty string when the map is empty).
// glue: Go stringutil.BuildStringFromLabels helper for setDataForServersInfo
fn build_string_from_labels(labels: &BTreeMap<String, String>) -> String {
    let mut out = String::new();
    for (idx, (k, v)) in labels.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(k);
        out.push('=');
        out.push_str(v);
    }
    out
}

/// Converts preloaded `infosync.GetAllServerInfo` entries to `INFORMATION_SCHEMA.TIDB_SERVERS_INFO`
/// 8-column datums (called in `build_mem_table`, N2).
// glue: row datum builder for setDataForServersInfo
pub(crate) fn build_servers_info_rows(
    mut servers: Vec<crate::glue::ServerInfoEntry>,
    hide_ip: bool,
) -> Vec<Vec<Datum>> {
    servers.sort_by(|a, b| a.ddl_id.cmp(&b.ddl_id));
    let mut rows = Vec::with_capacity(servers.len());
    for info in servers {
        rows.push(vec![
            str_datum(&info.ddl_id),
            if hide_ip {
                Datum::default()
            } else {
                str_datum(&info.ip)
            },
            new_int_datum(info.port as i64),
            new_int_datum(info.status_port as i64),
            str_datum(&info.lease),
            str_datum(&info.version),
            str_datum(&info.git_hash),
            str_datum(&build_string_from_labels(&info.labels)),
        ]);
    }
    rows
}

/// Converts preloaded `mysql.tidb_runaway_watch` rows to `INFORMATION_SCHEMA.RUNAWAY_WATCHES`
/// 9-column datums (called in `build_mem_table`, N2).
// glue: row datum builder for setDataFromRunawayWatches
pub(crate) fn build_runaway_watches_rows(
    raw_rows: Vec<crate::glue::RunawayWatchEntry>,
) -> Vec<Vec<Datum>> {
    let mut rows = Vec::with_capacity(raw_rows.len());
    for watch in raw_rows {
        rows.push(vec![
            new_int_datum(watch.id),
            str_datum(&watch.resource_group_name),
            str_datum(&watch.start_time),
            str_datum(&watch.end_time),
            str_datum(&watch.watch),
            str_datum(&watch.watch_text),
            str_datum(&watch.source),
            str_datum(&watch.action),
            str_datum(&watch.rule),
        ]);
    }
    rows
}

/// Converts a Rust `SystemTime` to a Go `time.Time` in the local timezone, matching
/// Go `types.FromGoTime(t)` on `time.Now()` timestamps.
// glue: SystemTime -> gostd::time::Time (local) helper for RL1 timestamps
fn system_time_to_go_time_local(t: SystemTime) -> gotime::Time {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => gotime::unix(d.as_secs() as i64, d.subsec_nanos() as i64).in_loc(&gotime::local()),
        Err(e) => {
            let d = e.duration();
            let sec = -(d.as_secs() as i64);
            let nsec = -(d.subsec_nanos() as i64);
            gotime::unix(sec, nsec).in_loc(&gotime::local())
        }
    }
}

/// Filters raw `mysql.user` attribute rows with [`new_user_attr_filter`] and converts them to
/// `INFORMATION_SCHEMA.USER_ATTRIBUTES` datums (called in `build_mem_table`, N2).
// glue: row filter and datum builder for setDataForUserAttributes
pub(crate) fn build_user_attributes_rows(
    raw_rows: Vec<crate::glue::UserAttributeEntry>,
    viewer: Option<&UserIdentity>,
    active_roles: &[RoleIdentity],
    pm: Option<&dyn PrivilegeManager>,
) -> Vec<Vec<Datum>> {
    if raw_rows.is_empty() {
        return Vec::new();
    }
    let filter = viewer.map(|v| new_user_attr_filter(active_roles, &v.username, &v.hostname, pm));
    let mut rows = Vec::with_capacity(raw_rows.len());
    for (user, host, attribute) in raw_rows {
        if let Some(ref f) = filter
            && !f.visible(&user, &host)
        {
            continue;
        }
        let attr_datum = match attribute {
            Some(s) if !s.is_empty() => str_datum(&s),
            _ => Datum::default(),
        };
        rows.push(vec![str_datum(&user), str_datum(&host), attr_datum]);
    }
    rows
}

/// `getAutoIncrementID` (`infoschema_reader.go:284-309`).
///
/// Read-only `tidb-rs` nodes hold no active write `AUTO_INCREMENT` lease allocator; mirrors Go's
/// uncached / unallocated branch (`!TableIsCached || alloc == nil || alloc.Base() == 0`) returning
/// `0` (`specs/D12.13-infoschema-reader/spec.md` §3.4(6)).
// go: getAutoIncrementID L2 (read-only node has no active auto_increment lease allocator; mirrors Go unallocated branch returning 0)
fn get_auto_increment_id(is: &InfoSchemaRef, tbl_info: &TableInfo) -> i64 {
    if !is.table_is_cached(tbl_info.id) {
        return 0;
    }
    0
}

/// Materializes `INFORMATION_SCHEMA.VARIABLES_INFO` rows in [`crate::memtable_reader::build_mem_table`]
/// while `&mut SessionVars` is available (N2).
///
/// Output order is deterministic (`REGISTRY.vars` registration order), whereas Go iterates a map
/// in random order (`[M-MAPORDER]`). `sees_restricted`: see `sys_var_hidden_for_sem`.
// glue: materialize VARIABLES_INFO rows in build_mem_table because GetSessionOrGlobalSystemVar needs &mut SessionVars (N2)
pub(crate) fn build_variables_info_rows(
    vars: &mut SessionVars,
    sees_restricted: bool,
) -> Vec<Vec<Datum>> {
    let store = tidb_base::config::get_global_config().store.clone();
    build_variables_info_rows_with_store(vars, &store, false, sees_restricted)
}

/// Testable core of [`build_variables_info_rows`] with explicit `store` and `in_test` arguments.
// glue: testable core of build_variables_info_rows with explicit store and intest.InTest
pub(crate) fn build_variables_info_rows_with_store(
    vars: &mut SessionVars,
    store: &str,
    in_test: bool,
    sees_restricted: bool,
) -> Vec<Vec<Datum>> {
    let sys_vars: Vec<_> = get_sys_vars().collect();
    let mut rows = Vec::with_capacity(sys_vars.len());
    for sv in sys_vars {
        if tidb_infoschema::memtables::sys_var_hidden_for_sem(sees_restricted, sv.name) {
            continue;
        }
        let current_val = vars
            .get_session_or_global_system_var(sv.name)
            .unwrap_or_default();
        let is_noop = if sv.is_noop { "YES" } else { "NO" };
        let def_val = if sv.has_global_scope() {
            global_system_variable_initial_value_for_store(sv.name, &sv.value, store, in_test)
        } else {
            sv.value.clone()
        };
        // MIN_VALUE and MAX_VALUE are only populated for numeric sysvars (TypeLonglong / Unsigned).
        let (min_val, max_val) = if matches!(sv.typ, TypeUnsigned | TypeInt | TypeFloat) {
            (new_int_datum(sv.min_value), new_uint_datum(sv.max_value))
        } else {
            (Datum::default(), Datum::default())
        };
        let possible_values = if sv.typ == TypeEnum {
            str_datum(&sv.possible_values.join(","))
        } else {
            Datum::default()
        };
        rows.push(vec![
            str_datum(sv.name),               // VARIABLE_NAME
            str_datum(&sv.scope.to_string()), // VARIABLE_SCOPE
            str_datum(&def_val),              // DEFAULT_VALUE
            str_datum(&current_val),          // CURRENT_VALUE
            min_val,                          // MIN_VALUE
            max_val,                          // MAX_VALUE
            possible_values,                  // POSSIBLE_VALUES
            str_datum(is_noop),               // IS_NOOP
        ]);
    }
    rows
}

/// `onlySchemaOrTableColumns` (`infoschema_reader.go:794-808`).
// go: onlySchemaOrTableColumns L1
fn only_schema_or_table_columns(columns: &[Arc<ColumnInfo>]) -> bool {
    if columns.len() <= 3 {
        return columns.iter().all(|c| {
            matches!(
                c.name.l.as_str(),
                "table_schema" | "table_name" | "table_catalog"
            )
        });
    }
    false
}

/// `onlySchemaOrTableColPredicates` (`infoschema_reader.go:810-821`).
// go: onlySchemaOrTableColPredicates L1
fn only_schema_or_table_col_predicates(predicates: &HashMap<String, BTreeSet<String>>) -> bool {
    predicates
        .keys()
        .all(|k| matches!(k.as_str(), "table_name" | "table_schema" | "table_catalog"))
}

/// Projects full table rows onto `out_columns` by column offset (`infoschema_reader.go:3449-3462`).
// go: adjustColumns L1
pub(crate) fn adjust_columns(
    input: &[Vec<Datum>],
    out_columns: &[Arc<ColumnInfo>],
    table: &TableInfo,
) -> Vec<Vec<Datum>> {
    let tbl_col_len = table.columns.as_ref().map_or(0, Vec::len);
    if out_columns.len() == tbl_col_len {
        return input.to_vec();
    }
    let mut rows = Vec::with_capacity(input.len());
    for full_row in input {
        let mut row = Vec::with_capacity(out_columns.len());
        for col in out_columns {
            row.push(full_row[col.offset as usize].clone());
        }
        rows.push(row);
    }
    rows
}

/// `extractStrCIStr` (`pkg/planner/core/memtable_infoschema_extractor.go:826-828`).
// go: pkg/planner/core/memtable_infoschema_extractor.go extractStrCIStr L1
fn extract_str_ci_str(str: &CIStr) -> &str {
    str.o.as_str()
}

/// `extractStrTableInfo` (`pkg/planner/core/memtable_infoschema_extractor.go:830-832`).
// go: pkg/planner/core/memtable_infoschema_extractor.go extractStrTableInfo L1
fn extract_str_table_info(tbl_info: &Arc<TableInfo>) -> &str {
    tbl_info.name.o.as_str()
}

/// Lists all schemas matching extracted predicates (`memtable_infoschema_extractor.go:117-127`).
// go: InfoSchemaBaseExtractor.ListSchemas L1
pub(crate) fn list_schemas(base: &InfoSchemaBaseExtractor, is: &InfoSchemaRef) -> Vec<CIStr> {
    let (extracted, unspecified) = list_predicate_schemas(base, is);
    if unspecified {
        let mut ret = is.all_schema_names();
        ret.sort_by(|a, b| a.l.cmp(&b.l));
        return base.filter_by_regexp(base.extractable_columns.schema, ret, extract_str_ci_str);
    }
    extracted
}

/// Lists schemas specified in exact predicates (`memtable_infoschema_extractor.go:131-146`).
/// Returns `(_, true)` when no exact schema predicate was extracted.
// go: InfoSchemaBaseExtractor.listPredicateSchemas L1
fn list_predicate_schemas(
    base: &InfoSchemaBaseExtractor,
    is: &InfoSchemaRef,
) -> (Vec<CIStr>, bool) {
    let schema_col = base.extractable_columns.schema;
    let schemas = base.get_schema_object_names(schema_col);
    if schemas.is_empty() {
        return (Vec::new(), true);
    }
    let mut ret = Vec::with_capacity(schemas.len());
    for s in schemas {
        if let Some(n) = is.schema_by_name(&s) {
            ret.push(n.name.clone());
        }
    }
    (
        base.filter_by_regexp(schema_col, ret, extract_str_ci_str),
        false,
    )
}

/// Asynchronously lists matching `(schemas, tables)` pairs from extracted predicates
/// (`memtable_infoschema_extractor.go:150-187`).
// go: InfoSchemaBaseExtractor.ListSchemasAndTables L2 (async TiKV meta lookup in executor)
pub(crate) async fn list_schemas_and_tables(
    base: &InfoSchemaBaseExtractor,
    is: &InfoSchemaRef,
) -> Result<(Vec<CIStr>, Vec<Arc<TableInfo>>), Error> {
    let ec = base.extractable_columns;
    let table_names = if !ec.table.is_empty() {
        base.get_schema_object_names(ec.table)
    } else {
        Vec::new()
    };
    if !ec.table_id.is_empty() {
        let table_ids = base.get_schema_object_names(ec.table_id);
        if !table_ids.is_empty() {
            let table_map = find_tables_by_id(is, &table_ids, &table_names).await?;
            let table_slice: Vec<Arc<TableInfo>> = table_map.into_values().collect();
            let table_slice = base.filter_by_regexp(ec.table, table_slice, extract_str_table_info);
            return Ok(find_schemas_for_tables(base, is, table_slice));
        }
    }
    if !ec.partition_id.is_empty() {
        let part_ids = base.get_schema_object_names(ec.partition_id);
        if !part_ids.is_empty() {
            let table_map = find_tables_by_part_id(is, &part_ids, &table_names).await?;
            let table_slice: Vec<Arc<TableInfo>> = table_map.into_values().collect();
            let table_slice = base.filter_by_regexp(ec.table, table_slice, extract_str_table_info);
            return Ok(find_schemas_for_tables(base, is, table_slice));
        }
    }
    if !table_names.is_empty() {
        let table_names = base.filter_by_regexp(ec.table, table_names, extract_str_ci_str);
        let schemas = list_schemas(base, is);
        return find_table_and_schema_by_name(is, &schemas, &table_names).await;
    }
    let schemas = list_schemas(base, is);
    list_tables_for_each_schema(base, is, &schemas).await
}

/// `findTablesByID` (`memtable_infoschema_extractor.go:617-644`).
// go: findTablesByID L2 (async table_by_id)
async fn find_tables_by_id(
    is: &InfoSchemaRef,
    table_ids: &[CIStr],
    table_names: &[CIStr],
) -> Result<BTreeMap<i64, Arc<TableInfo>>, Error> {
    let tbl_name_set: HashSet<&str> = table_names.iter().map(|n| n.l.as_str()).collect();
    let mut tables = BTreeMap::new();
    for tid in parse_ids(table_ids) {
        let Some(tbl) = is.table_by_id_checked(Ctx::background(), tid).await? else {
            continue;
        };
        let tbl_info = tbl.meta();
        if tbl_info.temp_table_type == TempTableLocal {
            continue;
        }
        if !tbl_name_set.is_empty() && !tbl_name_set.contains(tbl_info.name.l.as_str()) {
            continue;
        }
        tables.insert(tbl_info.id, Arc::clone(tbl_info));
    }
    Ok(tables)
}

/// `findTablesByPartID` (`memtable_infoschema_extractor.go:647-671`).
// go: findTablesByPartID L2 (async find_table_by_partition_id)
async fn find_tables_by_part_id(
    is: &InfoSchemaRef,
    part_ids: &[CIStr],
    table_names: &[CIStr],
) -> Result<BTreeMap<i64, Arc<TableInfo>>, Error> {
    let tbl_name_set: HashSet<&str> = table_names.iter().map(|n| n.l.as_str()).collect();
    let mut tables = BTreeMap::new();
    for pid in parse_ids(part_ids) {
        let (Some(tbl), _, _) = is.find_table_by_partition_id_checked(pid).await? else {
            continue;
        };
        let tbl_info = tbl.meta();
        if !tbl_name_set.is_empty() && !tbl_name_set.contains(tbl_info.name.l.as_str()) {
            continue;
        }
        tables.insert(tbl_info.id, Arc::clone(tbl_info));
    }
    Ok(tables)
}

/// `findTableAndSchemaByName` (`memtable_infoschema_extractor.go:673-715`).
// go: findTableAndSchemaByName L2 (async table_by_name)
async fn find_table_and_schema_by_name(
    is: &InfoSchemaRef,
    schemas: &[CIStr],
    table_names: &[CIStr],
) -> Result<(Vec<CIStr>, Vec<Arc<TableInfo>>), Error> {
    let mut pairs: Vec<(CIStr, Arc<TableInfo>)> = Vec::with_capacity(table_names.len());
    let ctx = with_refill_option(Ctx::background(), false);
    for n in table_names {
        for s in schemas {
            let tbl = match is.table_by_name(ctx.clone(), s, n).await {
                Ok(t) => t,
                Err(err) if tidb_infoschema::error::ErrTableNotExists.equal(&err) => continue,
                Err(err) => return Err(err),
            };
            let tbl_info = tbl.meta();
            if tbl_info.temp_table_type == TempTableLocal {
                continue;
            }
            pairs.push((s.clone(), Arc::clone(tbl_info)));
        }
    }
    pairs.sort_by(|(sa, ta), (sb, tb)| sa.l.cmp(&sb.l).then_with(|| ta.name.l.cmp(&tb.name.l)));
    let (schema_slice, table_slice) = pairs.into_iter().unzip();
    Ok((schema_slice, table_slice))
}

/// `listTablesForEachSchema` (`memtable_infoschema_extractor.go:717-741`).
// go: listTablesForEachSchema L2 (async schema_table_infos)
async fn list_tables_for_each_schema(
    base: &InfoSchemaBaseExtractor,
    is: &InfoSchemaRef,
    schemas: &[CIStr],
) -> Result<(Vec<CIStr>, Vec<Arc<TableInfo>>), Error> {
    let table_col = base.extractable_columns.table;
    let mut schema_slice = Vec::with_capacity(8);
    let mut table_slice = Vec::with_capacity(8);
    for s in schemas {
        let Some(tables) = is.schema_table_infos(Ctx::background(), s).await? else {
            continue;
        };
        let tables = base.filter_by_regexp(table_col, tables, extract_str_table_info);
        for t in tables {
            schema_slice.push(s.clone());
            table_slice.push(t);
        }
    }
    Ok((schema_slice, table_slice))
}

/// `findSchemasForTables` (`memtable_infoschema_extractor.go:746-795`).
///
/// Ruling R94 (#1189, Constitution Art. 9.3 `go-bug-fixed`): Go v8.5.8 mutates
/// `remains` inside `sort.Slice`'s `less` comparator, scrambling `TABLE_SCHEMA`
/// whenever more than 12 tables match. Pairing `(schema, table)` before sorting
/// preserves exact schema ownership for all cardinalities.
// go: findSchemasForTables L2 (R94: sorts (schema, table) pairs without mutating table slice in comparator)
fn find_schemas_for_tables(
    base: &InfoSchemaBaseExtractor,
    is: &InfoSchemaRef,
    table_slice: Vec<Arc<TableInfo>>,
) -> (Vec<CIStr>, Vec<Arc<TableInfo>>) {
    let (schemas, unspecified) = list_predicate_schemas(base, is);
    let mut pairs: Vec<(CIStr, Arc<TableInfo>)> = Vec::with_capacity(table_slice.len());
    for tbl in table_slice {
        let Some(db_info) = is.schema_by_id(tbl.dbid) else {
            tidb_base::log_warn!(
                "schema not found for table info",
                "tableID" => tbl.id,
                "dbID" => tbl.dbid,
            );
            continue;
        };
        if unspecified {
            pairs.push((db_info.name.clone(), tbl));
            continue;
        }
        if let Some(matched) = schemas.iter().find(|s| s.l == db_info.name.l) {
            pairs.push((matched.clone(), tbl));
        }
    }
    pairs.sort_by(|(sa, ta), (sb, tb)| sa.l.cmp(&sb.l).then_with(|| ta.name.l.cmp(&tb.name.l)));
    pairs.into_iter().unzip()
}

/// `InfoSchemaColumnsExtractor.ListTables` (`memtable_infoschema_extractor.go:884-903`).
// go: InfoSchemaColumnsExtractor.ListTables L2 (async TiKV meta lookup in executor)
async fn list_tables_for_columns(
    ex: &InfoSchemaColumnsExtractor,
    schema: &CIStr,
    is: &InfoSchemaRef,
) -> Result<Vec<Arc<TableInfo>>, Error> {
    let ec = ex.base.extractable_columns;
    let schemas = [schema.clone()];
    let table_names = if !ec.table.is_empty() {
        ex.base.get_schema_object_names(ec.table)
    } else {
        Vec::new()
    };
    if !table_names.is_empty() {
        let table_names = ex
            .base
            .filter_by_regexp(ec.table, table_names, extract_str_ci_str);
        let (_, tbl_infos) = find_table_and_schema_by_name(is, &schemas, &table_names).await?;
        return Ok(tbl_infos);
    }
    let (_, tbl_infos) = list_tables_for_each_schema(&ex.base, is, &schemas).await?;
    Ok(tbl_infos)
}

/// No-op [`GlobalVarAccessor`] for the fresh system [`SessionVars`] used during view expansion
/// (mirrors Go `runWithSystemSession`).
struct NoopGlobalVarAccessor;

impl GlobalVarAccessor for NoopGlobalVarAccessor {
    // glue: no-op GlobalVarAccessor for system SessionVars during view expansion
    fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    // glue: no-op GlobalVarAccessor for system SessionVars during view expansion
    fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
        Ok(())
    }
    // glue: no-op GlobalVarAccessor for system SessionVars during view expansion
    fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
        Ok(String::new())
    }
    // glue: no-op GlobalVarAccessor for system SessionVars during view expansion
    fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
        Ok(())
    }
}

/// Recursively preloads all tables and nested views referenced by `view_tbl`'s `SELECT` AST into
/// a shared [`tidb_planner::core::plan_cache_utils::PreloadedInfoSchema`] (D06.3 Part 2 §2.3).
// glue: async preloader avoiding SIEVE eviction misses during synchronous view expansion
async fn preload_view_tables(
    is: &InfoSchemaRef,
    schema: &CIStr,
    view_tbl: &Arc<TableInfo>,
    parse_opts: &ParseOptions,
) -> Result<tidb_planner::core::plan_cache_utils::PreloadedInfoSchema, Error> {
    let mut pinned = tidb_infoschema::PinnedTables::default();
    let mut queue: VecDeque<(String, String)> = VecDeque::new();
    let mut seen: HashSet<(String, String)> = HashSet::new();

    if let Some(t) = tidb_infoschema::table::mock_table_from_meta(Arc::clone(view_tbl)) {
        pinned.insert(&schema.l, t);
    }
    seen.insert((schema.l.clone(), view_tbl.name.l.clone()));

    if let Some(view_info) = view_tbl.view.as_deref()
        && let Ok(parsed) = tidb_parser::parse(&view_info.select_stmt, parse_opts)
        && let [view_stmt] = parsed.stmts.as_slice()
    {
        for (inner_schema, inner_table) in statement_table_names(view_stmt) {
            let db = if inner_schema.is_empty() {
                schema.o.clone()
            } else {
                inner_schema
            };
            queue.push_back((db, inner_table));
        }
    }

    while let Some((db, tbl_name)) = queue.pop_front() {
        let key = (db.to_ascii_lowercase(), tbl_name.to_ascii_lowercase());
        if !seen.insert(key.clone()) {
            continue;
        }
        match is
            .table_by_name(Ctx::background(), &CIStr::new(&db), &CIStr::new(&tbl_name))
            .await
        {
            Ok(tbl_ref) => {
                let meta = Arc::clone(tbl_ref.meta());
                pinned.insert(&key.0, tbl_ref);
                if let Some(inner_view) = meta.view.as_deref()
                    && let Ok(parsed) = tidb_parser::parse(&inner_view.select_stmt, parse_opts)
                    && let [inner_stmt] = parsed.stmts.as_slice()
                {
                    for (sub_schema, sub_table) in statement_table_names(inner_stmt) {
                        let sub_db = if sub_schema.is_empty() {
                            db.clone()
                        } else {
                            sub_schema
                        };
                        queue.push_back((sub_db, sub_table));
                    }
                }
            }
            Err(err)
                if blocked_by(&err).is_some()
                    || is_incompatible_metadata(&err)
                    || tidb_planner::core::plan_cache_utils::is_table_not_resident(&err)
                        .is_some() =>
            {
                return Err(err);
            }
            Err(_) => {}
        }
    }

    Ok(
        tidb_planner::core::plan_cache_utils::PreloadedInfoSchema::new(
            Arc::clone(is) as Arc<dyn InfoSchemaLookup>,
            Arc::new(pinned),
        ),
    )
}

/// Pre-expanded view outcome recorded in `build_mem_table` (before `Executor::open`).
pub(crate) enum ViewExpandResult {
    /// View expanded cleanly: holds `(output_names, column_types)` parallel slices.
    Expanded {
        output_names: Vec<Arc<FieldName>>,
        col_types: Vec<FieldType>,
    },
    /// Ordinary view error (e.g. broken/dropped base table): emitted as a warning when visited.
    Warning(Option<Error>),
}

/// The privilege checker of Go's system session, which has no privilege manager: every check
/// passes. The privileges of the statement's user on the view are checked by the callers.
struct SystemSessionPrivileges;

impl PrivilegeChecker for SystemSessionPrivileges {
    // glue: EvalContext.RequestVerification of a session without a privilege manager
    fn request_verification(&self, _: &str, _: &str, _: &str, _: mysql::PrivilegeType) -> bool {
        true
    }

    // glue: EvalContext.RequestDynamicVerification of a session without a privilege manager
    fn request_dynamic_verification(&self, _: &str, _: bool) -> bool {
        true
    }
}

/// Expands `view_tbl` using a fresh system session (`privilege_manager = None`,
/// `in_explain_stmt = false`, `current_db = ""`), mirroring Go `runWithSystemSession` +
/// `PlanBuilder.BuildDataSourceFromView` (`infoschema_reader.go:1130-1143`).
///
/// Propagates `blocked-by:*` and incompatible-metadata errors directly so they stop before
/// `Executor::open` (zero `bug_blocked_after_open`); wraps ordinary view errors into
/// [`ViewExpandResult::Warning`].
// glue: pre-open runWithSystemSession view expansion for INFORMATION_SCHEMA.COLUMNS / SHOW COLUMNS
pub(crate) async fn expand_view_for_columns(
    is: &InfoSchemaRef,
    schema: &CIStr,
    view_tbl: &Arc<TableInfo>,
    session_expr_ctx: &ExprContextRef,
    time_zone: &Arc<Location>,
    parse_opts: &ParseOptions,
) -> Result<ViewExpandResult, Error> {
    let preloaded = preload_view_tables(is, schema, view_tbl, parse_opts).await?;

    let mut sys_vars = SessionVars::new(Box::new(NoopGlobalVarAccessor));
    sys_vars.time_zone = Some(Arc::clone(time_zone));
    sys_vars.stmt_ctx_mut().set_time_zone(Arc::clone(time_zone));
    sys_vars.current_db.clear();

    let uv = Arc::clone(&sys_vars.state.user_vars);
    let sess_vars_prov: tidb_sessionctx::exprctx::OptionalEvalPropProviderRef =
        Arc::new(tidb_sessionctx::expropt::new_session_vars_provider(
            Arc::new(tidb_sessionctx::expropt::StaticExprSessionVars::new(
                Arc::clone(&uv),
                mysql::DefaultCharset,
                mysql::DefaultCollationName,
            )),
        ));
    let curr_user_prov: tidb_sessionctx::exprctx::OptionalEvalPropProviderRef = Arc::new(
        tidb_sessionctx::expropt::CurrentUserPropProvider(Arc::new(|| (None, Vec::new()))),
    );
    let privileges: PrivilegeCheckerRef = Arc::new(SystemSessionPrivileges);
    let mut props: Vec<tidb_sessionctx::exprctx::OptionalEvalPropProviderRef> = vec![
        sess_vars_prov,
        curr_user_prov,
        Arc::new(PrivilegeCheckerProvider(Arc::new(move || {
            Arc::clone(&privileges)
        }))),
    ];
    let session_eval_ctx = session_expr_ctx.get_eval_ctx();
    // Go's system session reads the newest schema, also when the statement reads an old one.
    if let Ok(Some(newest)) = InfoSchemaPropReader.get_domain_info_schema(&*session_eval_ctx) {
        props.push(Arc::new(InfoSchemaPropProvider(Arc::new(move |_| {
            Some(Arc::clone(&newest))
        }))));
    }
    // These describe the node, not the session, so the ones of the statement's session serve.
    // The advisory locks do too only as long as GET_LOCK() is not supported and no session holds
    // one: RELEASE_LOCK() is folded here, so with GET_LOCK() the view needs a lock context of
    // its own, or describing a view would release the locks of the user.
    props.extend(
        [OptPropKVStore, OptPropDDLOwnerInfo, OptPropAdvisoryLock]
            .into_iter()
            .filter_map(|key| session_eval_ctx.get_optional_prop_provider(key)),
    );
    let wh = Arc::new(new_static_warn_handler(0));
    let ev = es::new_eval_context(vec![
        es::with_type_flags(tidb_types::context::DefaultStmtFlags),
        es::with_sql_mode(mysql::SQLMode(0)),
        es::with_location(Some(Arc::clone(time_zone))),
        es::with_current_db(String::new()),
        es::with_warn_handler(Some(wh)),
        es::with_user_vars_reader(uv as _),
        // Mirror Go's fresh system session optional eval properties so foldable session-info
        // functions (`CONNECTION_ID()`, `CURRENT_RESOURCE_GROUP()`, `LAST_INSERT_ID()`,
        // `ROW_COUNT()`, `CURRENT_ROLE()`) fold during view expansion and keep `NotNullFlag`, and
        // functions that check a privilege when they are built (`TIDB_DECODE_SQL_DIGESTS()`) work.
        es::with_optional_property(props),
    ]);
    let cache_tracker = Arc::new(tidb_base::contextutil::new_plan_cache_tracker(None));
    let sys_expr_ctx: ExprContextRef = es::new_expr_context(vec![
        es::with_eval_ctx(ev),
        // Mirror Go's fresh system session (`UseCache() == false`): `es::new_expr_context` enables
        // plan cache by default, which defers `NOW()`/`CURDATE()`/`CURTIME()`/`UTC_TIMESTAMP()`/
        // `UNIX_TIMESTAMP()` without folding them and drops their `NotNullFlag` in `SHOW COLUMNS`.
        es::with_plan_cache_tracker(cache_tracker),
        es::with_charset(
            mysql::DefaultCharset.to_owned(),
            mysql::DefaultCollationName.to_owned(),
        ),
        es::with_default_collation_for_utf8mb4(mysql::DefaultCollationName.to_owned()),
    ]);

    let is_handle = InfoSchemaHandle(Arc::new(preloaded) as Arc<dyn InfoSchemaLookup>);
    let hp = Arc::new(new_qb_hint_handler());
    let no_exec = PlanBuilderOptNoExecution;
    let mut pb = new_plan_builder(&[&no_exec]);
    pb.init(&mut sys_vars, Some(is_handle), Some(hp));

    let mut pctx = PlanCtx::new(&mut sys_vars, Arc::clone(&sys_expr_ctx));
    // A fresh read-only system session (Go runWithSystemSession) never has dirty txn content.
    pctx.has_dirty_content = Some(Arc::new(|_| false));
    match pb.build_data_source_from_view(
        &mut pctx,
        schema.clone(),
        Arc::clone(view_tbl),
        HashMap::new(),
        HashMap::new(),
    ) {
        Ok(plan_id) => {
            let lp = pctx.arena.get(plan_id);
            let col_types: Vec<FieldType> = lp
                .schema(&pctx.arena)
                .columns
                .iter()
                .map(|c| c.get_type().clone())
                .collect();
            let output_names = lp.output_names(&pctx.arena).to_vec();
            Ok(ViewExpandResult::Expanded {
                output_names,
                col_types,
            })
        }
        Err(err) => {
            if blocked_by(&err).is_some()
                || is_incompatible_metadata(&err)
                || tidb_planner::core::plan_cache_utils::is_table_not_resident(&err).is_some()
            {
                return Err(err);
            }
            Ok(ViewExpandResult::Warning(Some(err)))
        }
    }
}

/// Checks whether a `ColumnInfo`'s default value is literally `"CURRENT_TIMESTAMP"`
/// (matching Go `switch col.GetDefaultValue() { case "CURRENT_TIMESTAMP": }` at L1217-1218).
// glue: Go col.GetDefaultValue() == "CURRENT_TIMESTAMP" check
fn is_literal_current_timestamp_default(col: &ColumnInfo) -> bool {
    match col.get_default_value() {
        DefaultValueRef::Bytes(b) => b == b"CURRENT_TIMESTAMP",
        DefaultValueRef::Value(tidb_model::AnyValue::GoString(b)) => b == b"CURRENT_TIMESTAMP",
        DefaultValueRef::Value(tidb_model::AnyValue::Value(
            tidb_base::gostd::json::Value::String(s),
        )) => s == "CURRENT_TIMESTAMP",
        _ => false,
    }
}

/// `calcCharOctLength` (`infoschema_reader.go:1263-1269`).
// go: calcCharOctLength L1
fn calc_char_oct_length(len_in_char: isize, cs: &str) -> isize {
    let mut len_in_bytes = len_in_char;
    let (desc, err) = gocharset::get_charset_info(cs);
    if err.is_ok()
        && let Some(desc) = desc
    {
        len_in_bytes = desc.maxlen * len_in_char;
    }
    len_in_bytes
}

/// `hugeMemTableRetriever` (`pkg/executor/infoschema_reader.go:1017-1261`).
///
/// Reuses the single-pass candidate table list enumerated, privilege-filtered, preflighted for
/// `D09.2` expression defaults, and view-expanded in [`Self::build`] (before `Executor::open`,
/// spec §2.2(3)). Yields at least `batch` (1,024) rows per non-final call without splitting a
/// table across batches.
pub(crate) struct HugeMemTableRetriever {
    table: Arc<TableInfo>,
    columns: Vec<Arc<ColumnInfo>>,
    extractor: InfoSchemaColumnsExtractor,
    candidates: Vec<(CIStr, Arc<TableInfo>, mysql::PrivilegeType)>,
    cand_idx: usize,
    view_results: HashMap<i64, ViewExpandResult>,
    rows: Vec<Vec<Datum>>,
    batch: usize,
    retrieved: bool,
    expr_ctx: ExprContextRef,
}

impl HugeMemTableRetriever {
    /// Enumerates candidate tables once before `Executor::open`, enforces `AllColumnPrivs` first,
    /// preflights `D09.2` `TypeTimestamp` expression defaults, and pre-expands visible views in
    /// `(schema, table)` order (spec §2.2(3)).
    // go-part: hugeMemTableRetriever.setDataForColumns
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn build(
        table: Arc<TableInfo>,
        columns: Vec<Arc<ColumnInfo>>,
        extractor: Option<Box<dyn MemTablePredicateExtractor>>,
        is: InfoSchemaRef,
        view_is: InfoSchemaRef,
        privilege_manager: Option<Arc<dyn PrivilegeManager>>,
        active_roles: Vec<RoleIdentity>,
        expr_ctx: ExprContextRef,
        time_zone: Arc<Location>,
        parse_opts: ParseOptions,
    ) -> Result<Self, Error> {
        let ex = extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<InfoSchemaColumnsExtractor>())
            .ok_or_else(|| {
                tidb_base::errors::new("wrong extractor type, expected InfoSchemaColumnsExtractor")
            })?
            .clone();

        if ex.base.skip_request {
            return Ok(Self {
                table,
                columns,
                extractor: ex,
                candidates: Vec::new(),
                cand_idx: 0,
                view_results: HashMap::new(),
                rows: Vec::new(),
                batch: MAX_RETRIEVE_COUNT,
                retrieved: true,
                expr_ctx,
            });
        }

        let dbs = list_schemas(&ex.base, &is);
        let mut candidates = Vec::new();
        let mut view_results: HashMap<i64, ViewExpandResult> = HashMap::new();

        for schema in dbs {
            let tables = list_tables_for_columns(&ex, &schema, &is).await?;
            for tbl in tables {
                // Strictly check AllColumnPrivs FIRST before D09.2 preflight or view expansion
                // (Go setDataForColumnsWithOneTable L1098-1110, spec §2.2(3)).
                let mut priv_ = mysql::PrivilegeType(0);
                if let Some(checker) = privilege_manager.as_deref() {
                    let mut has_privs = false;
                    for &p in mysql::AllColumnPrivs {
                        if checker.request_verification(
                            &active_roles,
                            &schema.l,
                            &tbl.name.l,
                            "",
                            p,
                        ) {
                            has_privs = true;
                            priv_ = priv_ | p;
                        }
                    }
                    if !has_privs {
                        continue;
                    }
                }

                // Preflight `blocked-by:D09.2` TypeTimestamp expression defaults on selected
                // columns before open(). Only propagate blocked/incompatible-metadata errors;
                // ignore other default-value errors like Go (`infoschema_reader.go:1221-1224`).
                let (selected_cols, _) = ex.list_columns(&tbl);
                for col in &selected_cols {
                    if col.field_type.get_type() == mysql::TypeTimestamp
                        && col.default_is_expr
                        && !is_literal_current_timestamp_default(col)
                    {
                        let desc = new_col_desc(&to_column(Arc::clone(col)));
                        if let Some(ref raw) = desc.default_value
                            && raw.as_slice() != ZeroDatetimeStr.as_bytes()
                            && let Err(err) = get_col_default_value(&*expr_ctx, col.as_ref())
                            && (blocked_by(&err).is_some() || is_incompatible_metadata(&err))
                        {
                            return Err(err);
                        }
                    }
                }

                // Pre-expand visible views in (schema, table) order before open() using the
                // latest domain InfoSchema (`view_is`), matching Go's `runWithSystemSession`
                // (`infoschema_reader.go:1130-1134`).
                if tbl.is_view() && !view_results.contains_key(&tbl.id) {
                    let res = expand_view_for_columns(
                        &view_is,
                        &schema,
                        &tbl,
                        &expr_ctx,
                        &time_zone,
                        &parse_opts,
                    )
                    .await?;
                    view_results.insert(tbl.id, res);
                }

                candidates.push((schema.clone(), tbl, priv_));
            }
        }

        Ok(Self {
            table,
            columns,
            extractor: ex,
            candidates,
            cand_idx: 0,
            view_results,
            rows: Vec::with_capacity(MAX_RETRIEVE_COUNT),
            batch: MAX_RETRIEVE_COUNT,
            retrieved: false,
            expr_ctx,
        })
    }

    /// `hugeMemTableRetriever.retrieve` (`infoschema_reader.go:1037-1063`).
    // go: hugeMemTableRetriever.retrieve L2 (reuses pre-enumerated candidates & pre-expanded views from build_mem_table)
    pub(crate) fn retrieve(&mut self, ctx: &ExecCtx) -> Result<Vec<Vec<Datum>>, Error> {
        if self.retrieved {
            return Ok(Vec::new());
        }
        self.set_data_for_columns(ctx);
        self.retrieved = self.rows.is_empty();
        Ok(adjust_columns(&self.rows, &self.columns, &self.table))
    }

    /// `hugeMemTableRetriever.setDataForColumns` (`infoschema_reader.go:1065-1089`).
    // go: hugeMemTableRetriever.setDataForColumns L2 (iterates single-pass pre-enumerated candidates)
    fn set_data_for_columns(&mut self, ctx: &ExecCtx) {
        self.rows.clear();
        while self.cand_idx < self.candidates.len() {
            let idx = self.cand_idx;
            self.cand_idx += 1;
            let schema = self.candidates[idx].0.clone();
            let tbl = Arc::clone(&self.candidates[idx].1);
            let priv_ = self.candidates[idx].2;
            if self.set_data_for_columns_with_one_table(ctx, &schema, &tbl, priv_) {
                return;
            }
        }
    }

    /// `hugeMemTableRetriever.setDataForColumnsWithOneTable` (`infoschema_reader.go:1091-1114`).
    // go: hugeMemTableRetriever.setDataForColumnsWithOneTable L1
    fn set_data_for_columns_with_one_table(
        &mut self,
        ctx: &ExecCtx,
        schema: &CIStr,
        tbl: &Arc<TableInfo>,
        priv_: mysql::PrivilegeType,
    ) -> bool {
        self.data_for_columns_in_table(ctx, schema, tbl, priv_);
        self.rows.len() >= self.batch
    }

    /// `hugeMemTableRetriever.dataForColumnsInTable` (`infoschema_reader.go:1116-1261`).
    // go: hugeMemTableRetriever.dataForColumnsInTable L1
    fn data_for_columns_in_table(
        &mut self,
        ctx: &ExecCtx,
        schema: &CIStr,
        tbl: &Arc<TableInfo>,
        priv_: mysql::PrivilegeType,
    ) {
        if tbl.is_view()
            && let Some(ViewExpandResult::Warning(err_slot)) = self.view_results.get_mut(&tbl.id)
        {
            if let Some(err) = err_slot.take() {
                ctx.stmt.append_warning(err);
            }
            return;
        }

        let (cols, ordinal_pos) = self.extractor.list_columns(tbl);
        let priv_str =
            priv_to_string(priv_, mysql::AllColumnPrivs, &mysql::Priv2Str).to_ascii_lowercase();

        for (i, col) in cols.iter().enumerate() {
            let mut ft: &FieldType = &col.field_type;
            if tbl.is_view()
                && let Some(ViewExpandResult::Expanded {
                    output_names,
                    col_types,
                }) = self.view_results.get(&tbl.id)
            {
                let idx = find_field_name_idx_by_col_name(output_names, &col.name.l);
                if idx >= 0
                    && let Some(view_ft) = col_types.get(idx as usize)
                {
                    ft = view_ft;
                }
            }

            let mut char_max_len: Option<isize> = None;
            let mut char_oct_len: Option<isize> = None;
            let mut numeric_precision: Option<isize> = None;
            let mut numeric_scale: Option<isize> = None;
            let mut datetime_precision: Option<isize> = None;

            let mut col_len = ft.get_flen();
            let mut decimal = ft.get_decimal();
            let (default_flen, default_decimal) =
                mysql::get_default_field_length_and_decimal(ft.get_type());
            if decimal == UnspecifiedLength {
                decimal = default_decimal;
            }
            if col_len == UnspecifiedLength {
                col_len = default_flen;
            }

            if ft.get_type() == mysql::TypeSet {
                let elems = ft.get_elems().unwrap_or(&[]);
                col_len = 0;
                for ele in elems {
                    col_len += ele.len() as isize;
                }
                if !elems.is_empty() {
                    col_len += (elems.len() - 1) as isize;
                }
                char_max_len = Some(col_len);
                char_oct_len = Some(calc_char_oct_length(col_len, ft.get_charset()));
            } else if ft.get_type() == mysql::TypeEnum {
                let elems = ft.get_elems().unwrap_or(&[]);
                col_len = 0;
                for ele in elems {
                    let l = ele.len() as isize;
                    if l > col_len {
                        col_len = l;
                    }
                }
                char_max_len = Some(col_len);
                char_oct_len = Some(calc_char_oct_length(col_len, ft.get_charset()));
            } else if is_string(ft.get_type()) {
                char_max_len = Some(col_len);
                char_oct_len = Some(calc_char_oct_length(col_len, ft.get_charset()));
            } else if is_type_fractionable(ft.get_type()) {
                datetime_precision = Some(decimal);
            } else if is_type_numeric(ft.get_type()) {
                numeric_precision = Some(col_len);
                if (ft.get_type() != mysql::TypeFloat && ft.get_type() != mysql::TypeDouble)
                    || decimal != -1
                {
                    numeric_scale = Some(decimal);
                }
            } else if ft.get_type() == mysql::TypeNull {
                char_max_len = Some(0);
                char_oct_len = Some(0);
            }

            let column_type = ft.info_schema_str();
            let column_desc = new_col_desc(&to_column(Arc::clone(col)));
            let mut column_default = Datum::default();
            if let Some(raw) = column_desc.default_value {
                let mut out_bytes = raw;
                if !is_literal_current_timestamp_default(col) {
                    if ft.get_type() == mysql::TypeTimestamp
                        && out_bytes.as_slice() != ZeroDatetimeStr.as_bytes()
                        && let Ok(time_value) = get_col_default_value(&*self.expr_ctx, col.as_ref())
                    {
                        out_bytes = time_value.get_mysql_time().string();
                    }
                    if ft.get_type() == mysql::TypeBit && !col.default_is_expr {
                        out_bytes = BinaryLiteral(out_bytes)
                            .to_bit_literal_string(true)
                            .into_bytes();
                    }
                }
                column_default = new_bytes_datum(out_bytes);
            }

            let mut col_type = ft.get_type();
            if col_type == mysql::TypeVarString {
                col_type = mysql::TypeVarchar;
            }
            let data_type = type_to_str(col_type, ft.get_charset());

            let opt_int = |v: Option<isize>| match v {
                Some(n) => new_int_datum(n as i64),
                None => Datum::default(),
            };
            let opt_str = |v: Option<String>| match v {
                Some(s) => str_datum(&s),
                None => Datum::default(),
            };

            self.rows.push(vec![
                str_datum(CatalogVal),                 // TABLE_CATALOG
                str_datum(&schema.o),                  // TABLE_SCHEMA
                str_datum(&tbl.name.o),                // TABLE_NAME
                str_datum(&col.name.o),                // COLUMN_NAME
                new_int_datum(ordinal_pos[i] as i64),  // ORDINAL_POSITION
                column_default,                        // COLUMN_DEFAULT
                str_datum(&column_desc.null),          // IS_NULLABLE
                str_datum(&data_type),                 // DATA_TYPE
                opt_int(char_max_len),                 // CHARACTER_MAXIMUM_LENGTH
                opt_int(char_oct_len),                 // CHARACTER_OCTET_LENGTH
                opt_int(numeric_precision),            // NUMERIC_PRECISION
                opt_int(numeric_scale),                // NUMERIC_SCALE
                opt_int(datetime_precision),           // DATETIME_PRECISION
                opt_str(column_desc.charset),          // CHARACTER_SET_NAME
                opt_str(column_desc.collation),        // COLLATION_NAME
                str_datum(&column_type),               // COLUMN_TYPE
                str_datum(&column_desc.key),           // COLUMN_KEY
                str_datum(&column_desc.extra),         // EXTRA
                str_datum(&priv_str),                  // PRIVILEGES
                str_datum(&column_desc.comment),       // COLUMN_COMMENT
                str_datum(&col.generated_expr_string), // GENERATION_EXPRESSION
            ]);
        }
    }
}

/// `tidbTrxTableRetriever` is the memtable retriever for `INFORMATION_SCHEMA.TIDB_TRX`
/// (`pkg/executor/infoschema_reader.go:3001-3114`).
pub(crate) struct TiDBTrxTableRetriever {
    columns: Vec<Arc<ColumnInfo>>,
    session_manager: Option<Arc<dyn SessionManager>>,
    privilege_manager: Option<Arc<dyn PrivilegeManager>>,
    active_roles: Vec<RoleIdentity>,
    user: Option<UserIdentity>,
    instance_addr: Option<String>,
    txn_info: Vec<tidb_sessionctx::session_mgr::TxnInfoSnapshot>,
    initialized: bool,
    retrieved: bool,
    cursor: usize,
    batch_size: usize,
}

impl TiDBTrxTableRetriever {
    /// Constructs a `TiDBTrxTableRetriever` from session state captured at build time (N2).
    // glue: struct literal constructor for tidbTrxTableRetriever
    pub(crate) fn new(
        columns: Vec<Arc<ColumnInfo>>,
        session_manager: Option<Arc<dyn SessionManager>>,
        privilege_manager: Option<Arc<dyn PrivilegeManager>>,
        active_roles: Vec<RoleIdentity>,
        user: Option<UserIdentity>,
    ) -> Self {
        Self {
            columns,
            session_manager,
            privilege_manager,
            active_roles,
            user,
            instance_addr: None,
            txn_info: Vec::new(),
            initialized: false,
            retrieved: false,
            cursor: 0,
            batch_size: 1024,
        }
    }

    /// Attaches the local `IP:StatusPort` instance address for `CLUSTER_TIDB_TRX` (`D12.13 CSD8c`).
    // glue: builder setter for infoschema.GetInstanceAddr on TiDBTrxTableRetriever
    pub(crate) fn with_instance_addr(mut self, instance_addr: Option<String>) -> Self {
        self.instance_addr = instance_addr;
        self
    }

    /// Retrieves active user transactions in batches of 1024, projecting only `self.columns`.
    ///
    /// Users with `PROCESS` privilege see all active transactions; others see only their own.
    /// `CURRENT_SQL_DIGEST_TEXT` is resolved from the local in-memory `StmtSummaryByDigestMap`,
    /// and `MEM_BUFFER_BYTES` is `0` on this read-only node.
    // go: tidbTrxTableRetriever.retrieve L2 (local v1/v2 statements summary + disk history digest lookup; MEM_BUFFER_BYTES is 0 on read-only node)
    pub(crate) async fn retrieve(&mut self) -> Result<Vec<Vec<Datum>>, Error> {
        use tidb_sessionctx::txninfo;

        if self.retrieved {
            return Ok(Vec::new());
        }
        if !self.initialized {
            self.initialized = true;
            let Some(sm) = &self.session_manager else {
                self.retrieved = true;
                return Ok(Vec::new());
            };
            let has_process_priv = match &self.privilege_manager {
                Some(pm) => {
                    pm.request_verification(&self.active_roles, "", "", "", mysql::ProcessPriv)
                }
                None => true,
            };
            let info_list = sm.show_txn_list();
            self.txn_info = Vec::with_capacity(info_list.len());
            for info in info_list {
                if !has_process_priv
                    && let Some(login_user) = &self.user
                    && info.username != login_user.username
                {
                    continue;
                }
                self.txn_info.push(info);
            }
        }

        if self.cursor >= self.txn_info.len() {
            self.retrieved = true;
            return Ok(Vec::new());
        }
        let start = self.cursor;
        let end = (start + self.batch_size).min(self.txn_info.len());
        self.cursor = end;
        if self.cursor >= self.txn_info.len() {
            self.retrieved = true;
        }

        let need_digest_text = self
            .columns
            .iter()
            .any(|c| c.name.o == txninfo::CurrentSQLDigestTextStr);
        let mut digest_texts: HashMap<String, String> = HashMap::new();
        if need_digest_text {
            for info in &self.txn_info[start..end] {
                if !info.current_sql_digest.is_empty() {
                    digest_texts
                        .entry(info.current_sql_digest.clone())
                        .or_default();
                }
            }
            tidb_observe::stmtsummary::v2::lookup_digest_texts_async(&mut digest_texts).await?;
        }

        let mut res = Vec::with_capacity(end - start);
        for info in &self.txn_info[start..end] {
            let mut row = Vec::with_capacity(self.columns.len());
            for c in &self.columns {
                match c.name.o.as_str() {
                    col if col == ClusterTableInstanceColumnName => {
                        row.push(str_datum(self.instance_addr.as_deref().unwrap_or("")));
                    }
                    txninfo::CurrentSQLDigestTextStr => {
                        if let Some(text) = digest_texts.get(&info.current_sql_digest)
                            && !text.is_empty()
                        {
                            row.push(str_datum(text));
                        } else {
                            row.push(Datum::default());
                        }
                    }
                    txninfo::MemBufferBytesStr => {
                        // Read-only node never buffers DML mutations in MemDB.
                        row.push(new_int_datum(0));
                    }
                    col_name => {
                        row.push(info.to_datum(col_name));
                    }
                }
            }
            res.push(row);
        }
        Ok(res)
    }
}

/// `DDLJobsReaderExec` executes `INFORMATION_SCHEMA.DDL_JOBS` retrieval
/// (`pkg/executor/infoschema_reader.go:1687`).
pub struct DDLJobsReaderExec {
    base: crate::internal::exec::executor::BaseExecutorV2,
    retriever: crate::show_ddl_jobs::DDLJobRetriever,
    cache_jobs: Vec<tidb_model::Job>,
    is: Arc<tidb_infoschema::InfoSchemaV2>,
    store: Option<Arc<dyn tidb_kv::kv::Storage>>,
    priv_manager: Option<Arc<dyn PrivilegeManager>>,
    active_roles: Vec<RoleIdentity>,
}

impl DDLJobsReaderExec {
    /// Creates a new `DDLJobsReaderExec` capturing session state at build time (N2).
    // glue: struct literal constructor for DDLJobsReaderExec
    pub fn new(
        base: crate::internal::exec::executor::BaseExecutorV2,
        retriever: crate::show_ddl_jobs::DDLJobRetriever,
        is: Arc<tidb_infoschema::InfoSchemaV2>,
        store: Option<Arc<dyn tidb_kv::kv::Storage>>,
        priv_manager: Option<Arc<dyn PrivilegeManager>>,
        active_roles: Vec<RoleIdentity>,
    ) -> Self {
        Self {
            base,
            retriever,
            cache_jobs: Vec::new(),
            is,
            store,
            priv_manager,
            active_roles,
        }
    }
}

#[async_trait]
impl crate::internal::exec::executor::Executor for DDLJobsReaderExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.DDLJobsReaderExec"
    }

    // glue: M-SELF
    fn base(&self) -> &crate::internal::exec::executor::BaseExecutorV2 {
        &self.base
    }

    // glue: M-SELF
    fn base_mut(&mut self) -> &mut crate::internal::exec::executor::BaseExecutorV2 {
        &mut self.base
    }

    /// Open initializes running DDL jobs and the history DDL job iterator over a fresh-TSO
    /// snapshot (`pkg/executor/infoschema_reader.go:1697`).
    // go: DDLJobsReaderExec.Open L2 (uses fresh-TSO KV snapshot instead of GetSysSession/NewTxn)
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        self.retriever.is = Some(Arc::clone(&self.is));
        self.retriever.active_roles = self.active_roles.clone();
        self.retriever.initial(self.store.as_ref()).await
    }

    /// Next streams running DDL jobs followed by history DDL jobs in chunks
    /// (`pkg/executor/infoschema_reader.go:1725`).
    // go: DDLJobsReaderExec.Next L2 (R96 / #1215: loops past any empty privilege-filtered batch — initial or intermediate — instead of returning early EOF)
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        let cap = self.max_chunk_size().max(1) as usize;
        req.grow_and_reset(cap);
        let checker = self.priv_manager.as_deref();

        loop {
            let mut count = 0usize;
            // Append running DDL jobs.
            if self.retriever.cursor < self.retriever.running_jobs.len() {
                let remaining = self.retriever.running_jobs.len() - self.retriever.cursor;
                let num = cap.min(remaining);
                let start = self.retriever.cursor;
                self.retriever.cursor += num;
                count += num;
                for i in start..start + num {
                    let job = &self.retriever.running_jobs[i];
                    self.retriever
                        .append_job_to_chunk(req, job, checker, false)
                        .await;
                }
            }

            // Append history DDL jobs.
            if count < cap && self.retriever.history_job_iter.is_some() {
                let need = cap - count;
                let batch = if let Some(iter) = self.retriever.history_job_iter.as_mut() {
                    iter.get_last_jobs(need).await?
                } else {
                    Vec::new()
                };
                self.cache_jobs = batch;
                for job in &self.cache_jobs {
                    self.retriever
                        .append_job_to_chunk(req, job, checker, false)
                        .await;
                }
                self.retriever.cursor += self.cache_jobs.len();
                count += self.cache_jobs.len();
            }

            if req.num_rows() > 0 || count == 0 {
                break;
            }
        }
        Ok(())
    }

    /// Close releases the history iterator and buffered jobs (`pkg/executor/infoschema_reader.go:1756`).
    // go: DDLJobsReaderExec.Close L2 (no sys session to release; drops snapshot iterator and job cache)
    async fn close(&mut self) -> Result<(), Error> {
        self.retriever.running_jobs.clear();
        self.retriever.history_job_iter = None;
        self.cache_jobs.clear();
        Ok(())
    }
}

/// `deadlocksTableRetriever` (`infoschema_reader.go:3307-3447`) for
/// `INFORMATION_SCHEMA.DEADLOCKS` (`D12.13 RL4`).
pub(crate) struct DeadlocksTableRetriever {
    table: Arc<TableInfo>,
    columns: Vec<Arc<ColumnInfo>>,
    is: Arc<tidb_infoschema::infoschema_v2::InfoSchemaV2>,
    has_process_priv: bool,
    instance_addr: Option<String>,
    deadlocks: Vec<Arc<crate::deadlock_history::DeadlockRecord>>,
    initialized: bool,
    retrieved: bool,
    total_rows: usize,
    batch_size: usize,
    processed_rows: usize,
    current_idx: usize,
    current_wait_chain_idx: usize,
}

impl DeadlocksTableRetriever {
    /// Constructs a `DeadlocksTableRetriever` with build-time session snapshots (N2).
    /// Privilege enforcement (`1227`) intentionally runs in [`Self::retrieve`] so `EXPLAIN` and
    /// `LIMIT 0` match Go v8.5.8.
    // glue: constructor for deadlocksTableRetriever in build_mem_table
    pub(crate) fn new(
        table: Arc<TableInfo>,
        columns: Vec<Arc<ColumnInfo>>,
        is: Arc<tidb_infoschema::infoschema_v2::InfoSchemaV2>,
        has_process_priv: bool,
    ) -> Self {
        Self {
            table,
            columns,
            is,
            has_process_priv,
            instance_addr: None,
            deadlocks: Vec::new(),
            initialized: false,
            retrieved: false,
            total_rows: 0,
            batch_size: 1024,
            processed_rows: 0,
            current_idx: 0,
            current_wait_chain_idx: 0,
        }
    }

    /// Attaches the local `IP:StatusPort` instance address for `CLUSTER_DEADLOCKS` (`D12.13 CSD8c`).
    // glue: builder setter for infoschema.GetInstanceAddr on DeadlocksTableRetriever
    pub(crate) fn with_instance_addr(mut self, instance_addr: Option<String>) -> Self {
        self.instance_addr = instance_addr;
        self
    }

    /// `deadlocksTableRetriever.nextIndexPair` (`infoschema_reader.go:3319-3329`).
    // go: deadlocksTableRetriever.nextIndexPair L1
    fn next_index_pair(&self, mut idx: usize, mut wait_chain_idx: usize) -> (usize, usize) {
        wait_chain_idx += 1;
        if wait_chain_idx >= self.deadlocks[idx].wait_chain.len() {
            wait_chain_idx = 0;
            idx += 1;
            while idx < self.deadlocks.len() && self.deadlocks[idx].wait_chain.is_empty() {
                idx += 1;
            }
        }
        (idx, wait_chain_idx)
    }

    /// `deadlocksTableRetriever.retrieve` (`infoschema_reader.go:3331-3447`).
    ///
    /// `CURRENT_SQL_DIGEST_TEXT` resolves digests against the local in-memory
    /// `StmtSummaryByDigestMap` (returning `NULL` on miss) rather than running Go's cluster-wide
    /// `SQLDigestTextRetriever.RetrieveGlobal` internal SQL (`CLUSTER_DEADLOCKS` and cross-node
    /// digest lookup belong to `cluster-storage-diag`).
    // go: deadlocksTableRetriever.retrieve L2 (CURRENT_SQL_DIGEST_TEXT uses local StmtSummaryByDigestMap instead of Go RetrieveGlobal internal SQL; privilege checked at execution time; skips leading empty-wait-chain records instead of Go's WaitChain[0] index-out-of-range panic)
    pub(crate) async fn retrieve(&mut self) -> Result<Vec<Vec<Datum>>, Error> {
        let _ = &self.table;
        if self.retrieved {
            return Ok(Vec::new());
        }
        if !self.initialized {
            if !self.has_process_priv {
                return Err(ErrSpecificAccessDenied.gen_with_stack_by_args(go_args!["PROCESS"]));
            }
            self.initialized = true;
            self.deadlocks = crate::deadlock_history::GlobalDeadlockHistory.get_all();
            self.total_rows = self.deadlocks.iter().map(|d| d.wait_chain.len()).sum();
            self.current_idx = 0;
            self.current_wait_chain_idx = 0;
            // Differs from Go: Go leaves currentIdx at 0 and panics on WaitChain[0] when a leading
            // record has an empty wait chain while totalRows > 0.
            while self.current_idx < self.deadlocks.len()
                && self.deadlocks[self.current_idx].wait_chain.is_empty()
            {
                self.current_idx += 1;
            }
        }

        if self.processed_rows >= self.total_rows {
            self.retrieved = true;
            return Ok(Vec::new());
        }
        let start = self.processed_rows;
        let end = (start + self.batch_size).min(self.total_rows);
        self.processed_rows = end;
        if self.processed_rows >= self.total_rows {
            self.retrieved = true;
        }

        let need_sql_text = self
            .columns
            .iter()
            .any(|c| c.name.o == crate::deadlock_history::ColCurrentSQLDigestTextStr);
        let mut digest_texts: HashMap<String, String> = HashMap::new();
        if need_sql_text {
            let (mut idx, mut wc_idx) = (self.current_idx, self.current_wait_chain_idx);
            for _ in start..end {
                if idx >= self.deadlocks.len() {
                    return Err(tidb_base::errors::new(
                        "reading information_schema.(cluster_)deadlocks table meets corrupted index",
                    ));
                }
                digest_texts
                    .entry(self.deadlocks[idx].wait_chain[wc_idx].sql_digest.clone())
                    .or_default();
                (idx, wc_idx) = self.next_index_pair(idx, wc_idx);
            }
            tidb_observe::stmtsummary::v2::lookup_digest_texts_async(&mut digest_texts).await?;
        }

        let mut res = Vec::with_capacity(end - start);
        for _ in start..end {
            if self.current_idx >= self.deadlocks.len() {
                return Err(tidb_base::errors::new(
                    "reading information_schema.(cluster_)deadlocks table meets corrupted index",
                ));
            }
            let deadlock = &self.deadlocks[self.current_idx];
            let wait_chain_item = &deadlock.wait_chain[self.current_wait_chain_idx];
            let mut row = Vec::with_capacity(self.columns.len());
            for c in &self.columns {
                if c.name.o == ClusterTableInstanceColumnName {
                    row.push(str_datum(self.instance_addr.as_deref().unwrap_or("")));
                } else if c.name.o == crate::deadlock_history::ColCurrentSQLDigestTextStr {
                    if let Some(text) = digest_texts.get(&wait_chain_item.sql_digest)
                        && !text.is_empty()
                    {
                        row.push(str_datum(text));
                    } else {
                        row.push(Datum::default());
                    }
                } else if c.name.o == crate::deadlock_history::ColKeyInfoStr {
                    let mut value = Datum::default();
                    if !wait_chain_item.key.is_empty() {
                        match crate::keydecoder::decode_key(&wait_chain_item.key, &self.is).await {
                            Ok(decoded) => match decoded.to_json_string() {
                                Ok(json) => value = str_datum(&json),
                                Err(err) => {
                                    tidb_base::log_warn!(
                                        "marshal decoded key info to JSON failed",
                                        "error" => &err,
                                    );
                                }
                            },
                            Err(err) => {
                                tidb_base::log_warn!(
                                    "decode key failed",
                                    "error" => &err,
                                );
                            }
                        }
                    }
                    row.push(value);
                } else {
                    row.push(deadlock.to_datum(self.current_wait_chain_idx, &c.name.o));
                }
            }
            res.push(row);
            (self.current_idx, self.current_wait_chain_idx) =
                self.next_index_pair(self.current_idx, self.current_wait_chain_idx);
        }
        Ok(res)
    }
}

/// Entry cached in [`TableStorageStatsRetriever::initial_tables`] (`pkg/executor/infoschema_reader.go:2407-2410`).
struct InitialTable {
    db: String,
    table: Arc<TableInfo>,
}

/// `tableStorageStatsRetriever` reads `INFORMATION_SCHEMA.TABLE_STORAGE_STATS`
/// (`pkg/executor/infoschema_reader.go:2361-2519`).
pub(crate) struct TableStorageStatsRetriever {
    table: Arc<TableInfo>,
    output_cols: Vec<Arc<ColumnInfo>>,
    retrieved: bool,
    initialized: bool,
    extractor: TableStorageStatsExtractor,
    initial_tables: Vec<InitialTable>,
    cur_table: usize,
    is: InfoSchemaRef,
    priv_mgr: Option<Arc<dyn PrivilegeManager>>,
    active_roles: Vec<RoleIdentity>,
    store: Option<Arc<dyn tidb_kv::kv::Storage>>,
    helper: Option<tidb_store::driver::helper::Helper>,
}

impl TableStorageStatsRetriever {
    // glue: constructor capturing session state in build_mem_table (N2)
    pub(crate) fn new(
        table: Arc<TableInfo>,
        output_cols: Vec<Arc<ColumnInfo>>,
        extractor: TableStorageStatsExtractor,
        is: InfoSchemaRef,
        priv_mgr: Option<Arc<dyn PrivilegeManager>>,
        active_roles: Vec<RoleIdentity>,
        store: Option<Arc<dyn tidb_kv::kv::Storage>>,
    ) -> Self {
        Self {
            table,
            output_cols,
            retrieved: false,
            initialized: false,
            extractor,
            initial_tables: Vec::new(),
            cur_table: 0,
            is,
            priv_mgr,
            active_roles,
            store,
            helper: None,
        }
    }

    /// `tableStorageStatsRetriever.retrieve` (`pkg/executor/infoschema_reader.go:2374-2405`).
    // go: tableStorageStatsRetriever.retrieve L2 (session/infoschema/privs/storage captured in build_mem_table, N2)
    pub(crate) async fn retrieve(&mut self) -> Result<Vec<Vec<Datum>>, Error> {
        if self.retrieved {
            return Ok(Vec::new());
        }
        if !self.initialized {
            self.initialize().await?;
        }
        if self.initial_tables.is_empty() || self.cur_table >= self.initial_tables.len() {
            self.retrieved = true;
            return Ok(Vec::new());
        }

        let rows = self.set_data_for_table_storage_stats().await?;
        let table_col_len = self.table.columns.as_ref().map_or(0, Vec::len);
        if self.output_cols.len() == table_col_len {
            return Ok(rows);
        }
        let mut ret_rows = Vec::with_capacity(rows.len());
        for full_row in rows {
            let mut row = Vec::with_capacity(self.output_cols.len());
            for col in &self.output_cols {
                row.push(full_row[col.offset as usize].clone());
            }
            ret_rows.push(row);
        }
        Ok(ret_rows)
    }

    /// `tableStorageStatsRetriever.initialize` (`pkg/executor/infoschema_reader.go:2412-2478`).
    // go: tableStorageStatsRetriever.initialize L2 (session/infoschema/privs/storage captured in build_mem_table, N2)
    async fn initialize(&mut self) -> Result<(), Error> {
        // If not specify the table_schema, return an error to avoid traverse all schemas and their tables.
        if self.extractor.table_schema.is_empty() {
            return Err(tidb_base::errors::new(
                "Please add where clause to filter the column TABLE_SCHEMA. For example, where TABLE_SCHEMA = 'xxx' or where TABLE_SCHEMA in ('xxx', 'yyy')",
            ));
        }

        // Filter the sys or memory schema.
        let mut databases = Vec::new();
        for schema in &self.extractor.table_schema {
            if !tidb_infoschema::metadef::is_mem_db(schema) {
                databases.push(schema.clone());
            }
        }

        // Privilege checker.
        let checker = |db: &str, table: &str| -> bool {
            if let Some(pm) = &self.priv_mgr {
                return pm.request_verification(
                    &self.active_roles,
                    db,
                    table,
                    "",
                    mysql::AllPrivMask,
                );
            }
            true
        };

        // Extract the tables to the initialTable.
        for db in databases {
            if self.extractor.table_name.is_empty() {
                let tbs = self
                    .is
                    .schema_table_infos(Ctx::background(), &CIStr::new(&db))
                    .await?
                    .unwrap_or_default();
                for tb in tbs {
                    if checker(&db, &tb.name.l) {
                        self.initial_tables.push(InitialTable {
                            db: db.clone(),
                            table: tb,
                        });
                    }
                }
            } else {
                for tb_name in &self.extractor.table_name {
                    // Match Go `infoschema_reader.go:2456` (`if tb, err := is.TableByName(...); err == nil`):
                    // skip on any lookup error (including incompatible metadata 1105) so the table is
                    // omitted safely without failing the whole query.
                    if let Ok(tb) = self
                        .is
                        .table_by_name(Ctx::background(), &CIStr::new(&db), &CIStr::new(tb_name))
                        .await
                    {
                        let meta = tb.meta();
                        if checker(&db, &meta.name.l) {
                            self.initial_tables.push(InitialTable {
                                db: db.clone(),
                                table: Arc::clone(meta),
                            });
                        }
                    }
                }
            }
        }

        // Cache the helper and return an error if PD unavailable.
        let Some(store) = self
            .store
            .as_ref()
            .filter(|s| s.diag_storage().is_some())
            .cloned()
        else {
            return Err(tidb_base::errors::new(
                "Information about TiKV region status can be gotten only when the storage is TiKV",
            ));
        };
        let helper = tidb_store::driver::helper::Helper::from_storage(store);
        let _ = helper.get_pd_addr().await?;
        self.helper = Some(helper);
        self.initialized = true;
        Ok(())
    }

    /// `tableStorageStatsRetriever.setDataForTableStorageStats` (`pkg/executor/infoschema_reader.go:2480-2519`).
    // go: tableStorageStatsRetriever.setDataForTableStorageStats L1
    async fn set_data_for_table_storage_stats(&mut self) -> Result<Vec<Vec<Datum>>, Error> {
        let helper = self
            .helper
            .as_ref()
            .ok_or_else(|| tidb_base::errors::new("helper not initialized"))?;
        let mut rows = Vec::with_capacity(1024);
        let mut count = 0usize;
        while self.cur_table < self.initial_tables.len() && count < 1024 {
            let tbl = &self.initial_tables[self.cur_table];
            let mut tbl_ids = Vec::with_capacity(1);
            tbl_ids.push(tbl.table.id);
            if let Some(part_info) = tbl.table.get_partition_info() {
                for part_def in part_info.definitions.iter().flatten() {
                    tbl_ids.push(part_def.id);
                }
            }
            for table_id in tbl_ids {
                let stats = helper.get_pd_region_stats(table_id, false).await?;
                let peer_count: i64 = stats.store_peer_count.values().copied().sum();
                rows.push(vec![
                    str_datum(&tbl.db),
                    str_datum(&tbl.table.name.o),
                    new_int_datum(table_id),
                    new_int_datum(peer_count),
                    new_int_datum(stats.count),
                    new_int_datum(stats.empty_count),
                    new_int_datum(stats.storage_size),
                    new_int_datum(stats.storage_keys),
                ]);
            }
            count += 1;
            self.cur_table += 1;
        }
        Ok(rows)
    }
}

use tidb_kv::diag::DiagResolvingLock;

/// `dataLockWaitsTableRetriever` (`pkg/executor/infoschema_reader.go:3117-3300`).
pub(crate) struct DataLockWaitsTableRetriever {
    table: Arc<TableInfo>,
    columns: Vec<Arc<ColumnInfo>>,
    is: InfoSchemaRef,
    domain_is: Option<InfoSchemaRef>,
    store: Option<Arc<dyn tidb_kv::kv::Storage>>,
    has_process_priv: bool,
    user: Option<UserIdentity>,
    kv_vars: tidb_kv::copr::Variables,
    lock_waits: Vec<tidb_kv::diag::DiagLockWaitEntry>,
    resolving_locks: Vec<DiagResolvingLock>,
    initialized: bool,
    retrieved: bool,
    total_rows: usize,
    processed_rows: usize,
    batch_size: usize,
}

impl DataLockWaitsTableRetriever {
    // glue: constructor for dataLockWaitsTableRetriever
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        table: Arc<TableInfo>,
        columns: Vec<Arc<ColumnInfo>>,
        is: InfoSchemaRef,
        domain_is: Option<InfoSchemaRef>,
        store: Option<Arc<dyn tidb_kv::kv::Storage>>,
        has_process_priv: bool,
        user: Option<UserIdentity>,
        kv_vars: tidb_kv::copr::Variables,
    ) -> Self {
        Self {
            table,
            columns,
            is,
            domain_is,
            store,
            has_process_priv,
            user,
            kv_vars,
            lock_waits: Vec::new(),
            resolving_locks: Vec::new(),
            initialized: false,
            retrieved: false,
            total_rows: 0,
            processed_rows: 0,
            batch_size: 1024,
        }
    }

    #[cfg(test)]
    fn with_resolving_locks(mut self, resolving_locks: Vec<DiagResolvingLock>) -> Self {
        self.resolving_locks = resolving_locks;
        self
    }

    /// Resolves SQL digest texts not found in the local `StmtSummaryByDigestMap` by fanning out
    /// a `kv.TiDB` (`AllTiDB`) DAG coprocessor request to `CLUSTER_STATEMENTS_SUMMARY` and (if
    /// still missing) `CLUSTER_STATEMENTS_SUMMARY_HISTORY` across all TiDB instances, matching
    /// Go `SQLDigestTextRetriever.RetrieveGlobal` (`pkg/expression/util.go:1805-1929`).
    // glue: cross-node AllTiDB CmdCop digest lookup replacing Go GetRestrictedSQLExecutor
    async fn lookup_cluster_digest_texts(
        &self,
        digest_texts: &mut HashMap<String, String>,
    ) -> Result<(), Error> {
        use protobuf::Message as _;
        use tidb_infoschema::cluster::{
            ClusterTableStatementsSummary, ClusterTableStatementsSummaryHistory,
        };
        use tidb_kv::kv::{ClientSendOption, ReqTypeDAG, Request};
        use tipb::{
            ColumnInfo as PbColInfo, DagRequest, EncodeType, ExecType, Executor as PbExecutor,
            Expr as PbExpr, ExprType, FieldType as PbFieldType, ScalarFuncSig, Selection,
            TableScan, UserIdentity as PbUserIdentity,
        };

        const FETCH_ALL_LIMIT: usize = 512;

        let Some(store) = self.store.as_ref() else {
            return Ok(());
        };
        let client = store.get_client();
        if !client.is_request_type_supported(ReqTypeDAG, 0) {
            return Ok(());
        }

        let info_db = CIStr::new("INFORMATION_SCHEMA");
        let ctx = tidb_kv::Context::default();
        for tbl_name in [
            ClusterTableStatementsSummary,
            ClusterTableStatementsSummaryHistory,
        ] {
            let mut missing: Vec<String> = digest_texts
                .iter()
                .filter_map(|(k, v)| if v.is_empty() { Some(k.clone()) } else { None })
                .collect();
            if missing.is_empty() {
                break;
            }
            missing.sort();

            let Ok(Some(tbl)) = self
                .is
                .table_by_name_resident(&info_db, &CIStr::new(tbl_name))
            else {
                continue;
            };
            let cols = tbl.meta().columns.as_deref().unwrap_or(&[]);
            let Some(digest_col) = cols
                .iter()
                .find(|c| c.name.o.eq_ignore_ascii_case("DIGEST"))
            else {
                continue;
            };
            let Some(text_col) = cols
                .iter()
                .find(|c| c.name.o.eq_ignore_ascii_case("DIGEST_TEXT"))
            else {
                continue;
            };

            let make_pb_col = |c: &ColumnInfo| {
                let mut pb = PbColInfo::default();
                pb.set_column_id(c.id);
                pb.set_tp(i32::from(c.field_type.get_type()));
                pb.set_collation(tidb_types::collate::collation_to_proto(
                    c.field_type.get_collate(),
                ));
                pb.set_column_len(c.field_type.get_flen() as i32);
                pb.set_decimal(c.field_type.get_decimal() as i32);
                pb.set_flag(c.field_type.get_flag() as i32);
                pb
            };

            let mut ts = TableScan::default();
            ts.set_table_id(tbl.meta().id);
            ts.set_columns(vec![make_pb_col(digest_col), make_pb_col(text_col)].into());
            let mut scan_exec = PbExecutor::default();
            scan_exec.set_tp(ExecType::TypeTableScan);
            scan_exec.set_tbl_scan(ts);

            let mut executors = vec![scan_exec];
            if missing.len() <= FETCH_ALL_LIMIT {
                let mut col0_ref = PbExpr::default();
                col0_ref.set_tp(ExprType::ColumnRef);
                let mut col0_val = Vec::new();
                tidb_codec::encode_int(&mut col0_val, 0);
                col0_ref.set_val(col0_val);
                let digest_collate =
                    tidb_types::collate::collation_to_proto(digest_col.field_type.get_collate());
                let mut col0_ft = PbFieldType::default();
                col0_ft.set_tp(i32::from(digest_col.field_type.get_type()));
                col0_ft.set_collate(digest_collate);
                col0_ft.set_flen(digest_col.field_type.get_flen() as i32);
                col0_ref.set_field_type(col0_ft);

                let mut children = Vec::with_capacity(missing.len() + 1);
                children.push(col0_ref);
                for d in &missing {
                    let mut lit = PbExpr::default();
                    lit.set_tp(ExprType::String);
                    lit.set_val(d.as_bytes().to_vec());
                    let mut ft = PbFieldType::default();
                    ft.set_tp(i32::from(mysql::TypeVarchar));
                    ft.set_collate(digest_collate);
                    ft.set_flen(d.len() as i32);
                    lit.set_field_type(ft);
                    children.push(lit);
                }
                let mut pred = PbExpr::default();
                pred.set_tp(ExprType::ScalarFunc);
                pred.set_sig(if missing.len() == 1 {
                    ScalarFuncSig::EqString
                } else {
                    ScalarFuncSig::InString
                });
                let mut pred_ft = PbFieldType::default();
                pred_ft.set_tp(i32::from(mysql::TypeLonglong));
                pred.set_field_type(pred_ft);
                pred.set_children(children.into());

                let mut sel = Selection::default();
                sel.set_conditions(vec![pred].into());
                let mut sel_exec = PbExecutor::default();
                sel_exec.set_tp(ExecType::TypeSelection);
                sel_exec.set_selection(sel);
                executors.push(sel_exec);
            }

            let mut dag = DagRequest::default();
            dag.set_executors(executors.into());
            dag.set_output_offsets(vec![0, 1]);
            dag.set_encode_type(EncodeType::TypeDefault);
            if let Some(u) = &self.user {
                let mut pb_user = PbUserIdentity::default();
                pb_user.set_user_name(u.username.clone());
                pb_user.set_user_host(u.hostname.clone());
                dag.set_user(pb_user);
            }
            let data = dag
                .write_to_bytes()
                .map_err(|e| tidb_base::errors::new(e.to_string()))?;

            let mut req = Request {
                tp: ReqTypeDAG,
                start_ts: u64::MAX,
                key_ranges: Some(tidb_kv::kv::new_non_partitioned_key_ranges(vec![
                    tidb_kv::key::KeyRange::default(),
                ])),
                data,
                concurrency: 4,
                store_type: tidb_base::kv::TiDB,
                ..Request::default()
            };
            req.request_source.request_source_internal = true;

            let mut resp = client
                .send_async(
                    &ctx,
                    &req,
                    Some(Box::new(self.kv_vars.clone())),
                    &ClientSendOption::default(),
                )
                .await?;
            let mut next_err: Option<Error> = None;
            loop {
                match resp.next(&ctx).await {
                    Ok(Some(subset)) => {
                        let raw = subset.get_data();
                        if raw.is_empty() {
                            continue;
                        }
                        let sel_resp: tipb::SelectResponse = match protobuf::parse_from_bytes(raw) {
                            Ok(r) => r,
                            Err(err) => {
                                next_err = Some(tidb_base::errors::new(err.to_string()));
                                break;
                            }
                        };
                        if sel_resp.has_error() {
                            next_err = Some(tidb_base::errors::new(
                                sel_resp.get_error().get_msg().to_owned(),
                            ));
                            break;
                        }
                        for chunk in sel_resp.get_chunks() {
                            let rows_data = chunk.get_rows_data();
                            if rows_data.is_empty() {
                                continue;
                            }
                            let datums = match tidb_codec::codec::decode(rows_data, 2) {
                                Ok(d) => d,
                                Err(err) => {
                                    next_err = Some(err);
                                    break;
                                }
                            };
                            for [digest_datum, text_datum] in datums.as_chunks::<2>().0 {
                                if digest_datum.is_null() || text_datum.is_null() {
                                    continue;
                                }
                                let digest =
                                    String::from_utf8_lossy(digest_datum.get_string()).into_owned();
                                let text =
                                    String::from_utf8_lossy(text_datum.get_string()).into_owned();
                                if !text.is_empty()
                                    && let Some(slot) = digest_texts.get_mut(&digest)
                                    && slot.is_empty()
                                {
                                    *slot = text;
                                }
                            }
                        }
                        if next_err.is_some() {
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(err) => {
                        next_err = Some(err);
                        break;
                    }
                }
            }
            let _ = resp.close();
            if let Some(err) = next_err {
                return Err(err);
            }
        }
        Ok(())
    }

    /// `dataLockWaitsTableRetriever.retrieve` (`pkg/executor/infoschema_reader.go:3127-3300`).
    ///
    /// Known differences vs Go v8.5.8:
    /// - Ruling `R99` (#1254): decodes `resource_group_tag` strictly for the current batch slice
    ///   `lock_waits[lock_waits_start..lock_waits_end]` instead of Go's `for i, lw := range r.lockWaits`
    ///   writing into `make([]string, end-start)`, which panics with index-out-of-range whenever
    ///   total rows exceed 1024.
    /// - `SQL_DIGEST_TEXT` resolves digests against the local `StmtSummaryByDigestMap` first and
    ///   fans out any missing digests to `CLUSTER_STATEMENTS_SUMMARY` /
    ///   `CLUSTER_STATEMENTS_SUMMARY_HISTORY` across `AllTiDB` via `kv.TiDB` `CmdCop`.
    /// - `resolving_locks` is fetched live from `store.diag_storage().resolving_locks()`
    ///   (`client-rust` `DiagClient::resolving_locks` / `LockResolverState::resolving`, `#1264`).
    // go: dataLockWaitsTableRetriever.retrieve L2 (R99/#1254 batch-sliced digest decode avoids >1024 OOB panic; cross-node digest lookup via AllTiDB CmdCop)
    pub(crate) async fn retrieve(&mut self) -> Result<Vec<Vec<Datum>>, Error> {
        let _ = &self.table;
        if self.retrieved {
            return Ok(Vec::new());
        }
        if !self.initialized {
            if !self.has_process_priv {
                return Err(ErrSpecificAccessDenied.gen_with_stack_by_args(go_args!["PROCESS"]));
            }
            self.initialized = true;
            let Some(store) = self.store.as_ref() else {
                self.retrieved = true;
                return Err(tidb_kv::error::ErrNotImplemented.clone());
            };
            match store.get_lock_waits().await {
                Ok(waits) => self.lock_waits = waits,
                Err(err) => {
                    self.retrieved = true;
                    return Err(err);
                }
            }
            if self.resolving_locks.is_empty()
                && let Some(diag) = store.diag_storage()
            {
                self.resolving_locks = diag.resolving_locks();
            }
            self.total_rows = self.lock_waits.len() + self.resolving_locks.len();
            self.batch_size = 1024;
        }

        if self.processed_rows >= self.total_rows {
            self.retrieved = true;
            return Ok(Vec::new());
        }
        let start = self.processed_rows;
        let end = (start + self.batch_size).min(self.total_rows);
        self.processed_rows = end;
        if self.processed_rows >= self.total_rows {
            self.retrieved = true;
        }

        let mut need_digest = false;
        let mut need_sql_text = false;
        for c in &self.columns {
            if c.name.o == DataLockWaitsColumnSQLDigestText {
                need_sql_text = true;
            } else if c.name.o == DataLockWaitsColumnSQLDigest {
                need_digest = true;
            }
        }

        let lock_waits_start = start.min(self.lock_waits.len());
        let resolving_start = start - lock_waits_start;
        let lock_waits_end = end.min(self.lock_waits.len());
        let resolving_end = end - lock_waits_end;
        let batch_lock_waits = &self.lock_waits[lock_waits_start..lock_waits_end];

        let mut digests: Vec<String> = Vec::new();
        if need_digest || need_sql_text {
            digests = Vec::with_capacity(batch_lock_waits.len());
            for lw in batch_lock_waits {
                match tidb_store::util::resourcegrouptag::decode_resource_group_tag(
                    &lw.resource_group_tag,
                ) {
                    Ok(digest_bytes) => {
                        digests.push(bytes_to_lower_hex(&digest_bytes));
                    }
                    Err(err) => {
                        tidb_base::log_warn!(
                            "failed to decode resource group tag",
                            "error" => &err,
                        );
                        digests.push(String::new());
                    }
                }
            }
        }

        let mut digest_texts: HashMap<String, String> = HashMap::new();
        if need_sql_text {
            for digest in &digests {
                if !digest.is_empty() {
                    digest_texts.entry(digest.clone()).or_default();
                }
            }
            tidb_observe::stmtsummary::v2::lookup_digest_texts_async(&mut digest_texts).await?;
            if digest_texts.values().any(String::is_empty) {
                self.lookup_cluster_digest_texts(&mut digest_texts).await?;
            }
        }

        let mut res = Vec::with_capacity(end - start);
        for (row_idx, lw) in batch_lock_waits.iter().enumerate() {
            let mut row = Vec::with_capacity(self.columns.len());
            for col in &self.columns {
                match col.name.o.as_str() {
                    DataLockWaitsColumnKey => row.push(str_datum(&bytes_to_upper_hex(&lw.key))),
                    DataLockWaitsColumnKeyInfo => {
                        let mut value = Datum::default();
                        match crate::keydecoder::decode_key(&lw.key, &self.is).await {
                            Ok(decoded) => match decoded.to_json_string() {
                                Ok(json) => value = str_datum(&json),
                                Err(err) => {
                                    tidb_base::log_warn!(
                                        "marshal decoded key info to JSON failed",
                                        "error" => &err,
                                    );
                                }
                            },
                            Err(err) => {
                                tidb_base::log_warn!(
                                    "decode key failed",
                                    "error" => &err,
                                );
                            }
                        }
                        row.push(value);
                    }
                    DataLockWaitsColumnTrxID => row.push(new_uint_datum(lw.txn)),
                    DataLockWaitsColumnCurrentHoldingTrxID => {
                        row.push(new_uint_datum(lw.wait_for_txn))
                    }
                    DataLockWaitsColumnSQLDigest => {
                        let digest = &digests[row_idx];
                        if digest.is_empty() {
                            row.push(Datum::default());
                        } else {
                            row.push(str_datum(digest));
                        }
                    }
                    DataLockWaitsColumnSQLDigestText => {
                        if let Some(text) = digest_texts.get(&digests[row_idx])
                            && !text.is_empty()
                        {
                            row.push(str_datum(text));
                        } else {
                            row.push(Datum::default());
                        }
                    }
                    _ => row.push(Datum::default()),
                }
            }
            res.push(row);
        }

        let domain_is = self.domain_is.as_ref().unwrap_or(&self.is);
        for resolving in &self.resolving_locks[resolving_start..resolving_end] {
            let mut row = Vec::with_capacity(self.columns.len());
            for col in &self.columns {
                match col.name.o.as_str() {
                    DataLockWaitsColumnKey => {
                        row.push(str_datum(&bytes_to_upper_hex(&resolving.key)))
                    }
                    DataLockWaitsColumnKeyInfo => {
                        let mut value = Datum::default();
                        match crate::keydecoder::decode_key(&resolving.key, domain_is).await {
                            Ok(decoded) => match decoded.to_json_string() {
                                Ok(json) => value = str_datum(&json),
                                Err(err) => {
                                    tidb_base::log_warn!(
                                        "marshal decoded key info to JSON failed",
                                        "error" => &err,
                                    );
                                }
                            },
                            Err(err) => {
                                tidb_base::log_warn!(
                                    "decode key failed",
                                    "error" => &err,
                                );
                            }
                        }
                        row.push(value);
                    }
                    DataLockWaitsColumnTrxID => row.push(new_uint_datum(resolving.txn_id)),
                    DataLockWaitsColumnCurrentHoldingTrxID => {
                        row.push(new_uint_datum(resolving.lock_txn_id))
                    }
                    DataLockWaitsColumnSQLDigest | DataLockWaitsColumnSQLDigestText => {
                        row.push(Datum::default());
                    }
                    _ => row.push(Datum::default()),
                }
            }
            res.push(row);
        }
        Ok(res)
    }
}

// glue: hex encoding helpers for DATA_LOCK_WAITS KEY / SQL_DIGEST
fn bytes_to_upper_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        let _ = write!(s, "{b:02X}");
    }
    s
}

fn bytes_to_lower_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        let _ = write!(s, "{b:02x}");
    }
    s
}

// glue: async Go net.ResolveTCPAddr("", raw) helper preferring first IPv4 unless literal IPv6
async fn resolve_tcp_addr(raw: &str) -> Option<std::net::SocketAddr> {
    if let Ok(sa) = raw.parse::<std::net::SocketAddr>() {
        return Some(sa);
    }
    let addrs: Vec<std::net::SocketAddr> = tokio::net::lookup_host(raw).await.ok()?.collect();
    addrs
        .iter()
        .find(|a| a.is_ipv4())
        .copied()
        .or_else(|| addrs.first().copied())
}

// glue: Go ServerInfo.ResolveLoopBackAddr (pkg/infoschema/tables.go:1821-1837)
async fn resolve_loopback_addr(address: &mut String, status_addr: &mut String) {
    let Some(a) = resolve_tcp_addr(address).await else {
        return;
    };
    let Some(s) = resolve_tcp_addr(status_addr).await else {
        return;
    };
    let a_lo = a.ip().is_loopback() || a.ip().is_unspecified();
    let s_lo = s.ip().is_loopback() || s.ip().is_unspecified();
    if a_lo && !s_lo {
        *address = std::net::SocketAddr::new(s.ip(), a.port()).to_string();
    } else if !a_lo && s_lo {
        *status_addr = std::net::SocketAddr::new(a.ip(), s.port()).to_string();
    }
}

// glue: Go fmt.Sprint formatter over gostd::json::Value for TiFlash JSONCompact cells
fn json_value_to_go_sprint(v: &tidb_base::gostd::json::Value) -> String {
    use tidb_base::gostd::json::Value;
    match v {
        Value::Null => "<nil>".to_owned(),
        Value::Bool(b) => b.to_string(),
        // `gostd::json::unmarshal` always produces `Value::Number(f64)`; `Value::Int` is only
        // reachable for programmatically constructed values.
        Value::Int(i) => i.to_string(),
        Value::Number(f) => tidb_base::gostd::strconv::format_float(*f, b'g', -1, 64),
        Value::String(s) => s.clone(),
        Value::Array(arr) => {
            let parts: Vec<String> = arr.iter().map(json_value_to_go_sprint).collect();
            format!("[{}]", parts.join(" "))
        }
        Value::Object(map) => {
            let parts: Vec<String> = map
                .iter()
                .map(|(k, v)| format!("{k}:{}", json_value_to_go_sprint(v)))
                .collect();
            format!("map[{}]", parts.join(" "))
        }
    }
}

/// `TiFlashSystemTableRetriever` (`pkg/executor/infoschema_reader.go:3465-3683`) serves
/// `INFORMATION_SCHEMA.TIFLASH_{TABLES,SEGMENTS,INDEXES}` via `DiagStorage::get_ti_flash_system_table`.
pub(crate) struct TiFlashSystemTableRetriever {
    table: Arc<TableInfo>,
    output_cols: Vec<Arc<ColumnInfo>>,
    is: InfoSchemaRef,
    store: Option<Arc<dyn tidb_kv::kv::Storage>>,
    extractor: TiFlashSystemTableExtractor,
    instance_ids: Vec<String>,
    instance_count: usize,
    instance_idx: usize,
    row_idx: usize,
    initialized: bool,
    retrieved: bool,
}

impl TiFlashSystemTableRetriever {
    // glue: constructor for TiFlashSystemTableRetriever
    pub(crate) fn new(
        table: Arc<TableInfo>,
        output_cols: Vec<Arc<ColumnInfo>>,
        is: InfoSchemaRef,
        store: Option<Arc<dyn tidb_kv::kv::Storage>>,
        extractor: TiFlashSystemTableExtractor,
    ) -> Self {
        Self {
            table,
            output_cols,
            is,
            store,
            extractor,
            instance_ids: Vec::new(),
            instance_count: 0,
            instance_idx: 0,
            row_idx: 0,
            initialized: false,
            retrieved: false,
        }
    }

    /// `TiFlashSystemTableRetriever.retrieve` (`pkg/executor/infoschema_reader.go:3478-3502`).
    // go: TiFlashSystemTableRetriever.retrieve L1
    pub(crate) async fn retrieve(&mut self) -> Result<Vec<Vec<Datum>>, Error> {
        if self.extractor.skip_request || self.retrieved {
            return Ok(Vec::new());
        }
        if !self.initialized {
            self.initialize().await?;
        }
        if self.instance_count == 0 || self.instance_idx >= self.instance_count {
            self.retrieved = true;
            return Ok(Vec::new());
        }
        loop {
            let rows = self.data_for_ti_flash_system_tables().await?;
            if !rows.is_empty() || self.instance_idx >= self.instance_count {
                return Ok(rows);
            }
        }
    }

    /// `TiFlashSystemTableRetriever.initialize` (`pkg/executor/infoschema_reader.go:3504-3527`).
    // go: TiFlashSystemTableRetriever.initialize L2 (uses DiagStorage::get_all_stores(true) instead of infoschema.GetStoreServerInfo)
    async fn initialize(&mut self) -> Result<(), Error> {
        let Some(diag) = self
            .store
            .as_deref()
            .and_then(tidb_kv::kv::Storage::diag_storage)
        else {
            return Err(tidb_base::errors::new(
                "not an TiKV or TiFlash store instance",
            ));
        };
        let stores = diag.get_all_stores(true).await?;
        for store in stores {
            let is_tiflash = store
                .labels
                .iter()
                .any(|l| l.key == "engine" && l.value == "tiflash");
            if !is_tiflash {
                continue;
            }
            let mut address = store.address;
            let mut status_addr = store.status_address;
            resolve_loopback_addr(&mut address, &mut status_addr).await;
            if !self.extractor.tiflash_instances.is_empty()
                && !self.extractor.tiflash_instances.contains(&address)
            {
                continue;
            }
            if status_addr.split(':').count() != 2 {
                return Err(tidb_base::errors::new(format!(
                    "node status addr: {status_addr} format illegal"
                )));
            }
            self.instance_ids.push(address);
            self.instance_count += 1;
        }
        self.initialized = true;
        Ok(())
    }

    /// `TiFlashSystemTableRetriever.dataForTiFlashSystemTables` (`pkg/executor/infoschema_reader.go:3545-3683`).
    // go: TiFlashSystemTableRetriever.dataForTiFlashSystemTables L2 (uses DiagStorage::get_ti_flash_system_table; keyspace not enabled in tidb-rs)
    async fn data_for_ti_flash_system_tables(&mut self) -> Result<Vec<Vec<Datum>>, Error> {
        const MAX_COUNT: usize = 1024;
        let target_table = match self.table.name.l.as_str() {
            "tiflash_tables" => "dt_tables",
            "tiflash_segments" => "dt_segments",
            "tiflash_indexes" => "dt_local_indexes",
            _ => "",
        };

        let mut filters = Vec::new();
        if !self.extractor.tidb_databases.is_empty() {
            filters.push(format!(
                "tidb_database IN ({})",
                self.extractor.tidb_databases.replace('"', "'")
            ));
        }
        if !self.extractor.tidb_tables.is_empty() {
            filters.push(format!(
                "tidb_table IN ({})",
                self.extractor.tidb_tables.replace('"', "'")
            ));
        }
        let mut sql = format!("SELECT * FROM system.{target_table}");
        if !filters.is_empty() {
            sql = format!("{sql} WHERE {}", filters.join(" AND "));
        }
        sql = format!("{sql} LIMIT {}, {MAX_COUNT}", self.row_idx);

        let Some(diag) = self
            .store
            .as_deref()
            .and_then(tidb_kv::kv::Storage::diag_storage)
        else {
            return Err(tidb_base::errors::new(
                "Get tiflash system tables can only run with tikv compatible storage",
            ));
        };
        let instance_id = self.instance_ids[self.instance_idx].clone();
        let timeout = std::time::Duration::from_secs(5 * 60);
        let raw_data = diag
            .get_ti_flash_system_table(&instance_id, &sql, timeout)
            .await?;

        let root = tidb_base::gostd::json::unmarshal(&raw_data).map_err(|e| {
            tidb_base::errors::new(format!("Failed to decode JSON from TiFlash: {e}"))
        })?;
        let obj = match &root {
            tidb_base::gostd::json::Value::Object(map) => map,
            _ => {
                return Err(tidb_base::errors::new(
                    "Failed to decode JSON from TiFlash: expected JSON object",
                ));
            }
        };

        let mut output_col_index_map: HashMap<&str, usize> =
            HashMap::with_capacity(self.output_cols.len());
        for (idx, c) in self.output_cols.iter().enumerate() {
            output_col_index_map.insert(c.name.l.as_str(), idx);
        }

        let mut tiflash_col_index_map: HashMap<usize, usize> = HashMap::new();
        if let Some(tidb_base::gostd::json::Value::Array(meta_arr)) = obj.get("meta") {
            for (ti_idx, col_val) in meta_arr.iter().enumerate() {
                if let tidb_base::gostd::json::Value::Object(col_map) = col_val
                    && let Some(tidb_base::gostd::json::Value::String(name)) = col_map.get("name")
                    && let Some(&out_idx) = output_col_index_map.get(name.to_lowercase().as_str())
                {
                    tiflash_col_index_map.insert(ti_idx, out_idx);
                }
            }
        }

        let data_rows = match obj.get("data") {
            Some(tidb_base::gostd::json::Value::Array(rows)) => rows.as_slice(),
            Some(tidb_base::gostd::json::Value::Null) | None => &[],
            Some(_) => {
                return Err(tidb_base::errors::new(
                    "Failed to decode JSON from TiFlash: expected JSON array for data",
                ));
            }
        };

        let mut output_rows = Vec::with_capacity(data_rows.len());
        for row_val in data_rows {
            let tidb_base::gostd::json::Value::Array(row_fields) = row_val else {
                return Err(tidb_base::errors::new(
                    "Failed to decode JSON from TiFlash: expected JSON array for data row",
                ));
            };
            if row_fields.is_empty() {
                continue;
            }
            let mut output_row = vec![Datum::default(); self.output_cols.len()];
            for (ti_idx, field_val) in row_fields.iter().enumerate() {
                let Some(&out_idx) = tiflash_col_index_map.get(&ti_idx) else {
                    continue;
                };
                if matches!(field_val, tidb_base::gostd::json::Value::Null) {
                    continue;
                }
                let val_str = json_value_to_go_sprint(field_val);
                let col = &self.output_cols[out_idx];
                match col.field_type.get_type() {
                    mysql::TypeVarchar => output_row[out_idx] = str_datum(&val_str),
                    mysql::TypeLonglong => {
                        let v: i64 = val_str.parse().map_err(|e| {
                            tidb_base::errors::new(format!("parse int64 '{val_str}': {e}"))
                        })?;
                        output_row[out_idx] = new_int_datum(v);
                    }
                    mysql::TypeDouble => {
                        let v: f64 = val_str.parse().map_err(|e| {
                            tidb_base::errors::new(format!("parse float64 '{val_str}': {e}"))
                        })?;
                        output_row[out_idx] = tidb_types::datum::new_float64_datum(v);
                    }
                    tp => {
                        return Err(tidb_base::errors::new(format!(
                            "Meet column of unknown type {tp}"
                        )));
                    }
                }
            }
            if let Some(last) = output_row.last_mut() {
                *last = str_datum(&instance_id);
            }

            // For TIFLASH_INDEXES, fill column_name and index_name from local InfoSchema.
            if self.table.name.l == "tiflash_indexes" {
                let mut logical_table_id = output_col_index_map
                    .get("table_id")
                    .map(|&i| output_row[i].get_int64())
                    .unwrap_or(0);
                if let Some(&belong_idx) = output_col_index_map.get("belonging_table_id")
                    && !output_row[belong_idx].is_null()
                {
                    let belonging_id = output_row[belong_idx].get_int64();
                    if belonging_id != -1 && belonging_id != 0 {
                        logical_table_id = belonging_id;
                    }
                }
                if let Some(tbl) = self
                    .is
                    .table_by_id(Ctx::background(), logical_table_id)
                    .await
                {
                    let table_info = tbl.meta();
                    let get_i64 = |col_name: &str, default_val: i64| -> i64 {
                        output_col_index_map
                            .get(col_name)
                            .and_then(|&i| {
                                (!output_row[i].is_null()).then(|| output_row[i].get_int64())
                            })
                            .unwrap_or(default_val)
                    };
                    let column_id = get_i64("column_id", 0);
                    let index_id = get_i64("index_id", 0);
                    if let Some(&col_name_idx) = output_col_index_map.get("column_name") {
                        output_row[col_name_idx] =
                            str_datum(&table_info.find_column_name_by_id(column_id));
                    }
                    if let Some(&idx_name_idx) = output_col_index_map.get("index_name") {
                        output_row[idx_name_idx] =
                            str_datum(&table_info.find_index_name_by_id(index_id));
                    }
                }
            }

            output_rows.push(output_row);
        }

        self.row_idx += output_rows.len();
        if output_rows.len() < MAX_COUNT {
            self.instance_idx += 1;
            self.row_idx = 0;
        }
        Ok(output_rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use tidb_infoschema::builder::new_builder;
    use tidb_infoschema::infoschema_v2::new_data;
    use tidb_model::{DBInfo, PartitionDefinition, PartitionInfo};
    use tidb_planner::core::memtable_infoschema_extractor::{
        InfoSchemaPartitionsExtractor, InfoSchemaTablesExtractor, TidbPartitionID, TidbTableID,
    };

    #[test]
    fn adjust_columns_projects_and_reorders() {
        let mk_col = |offset: isize, name: &str| {
            Arc::new(ColumnInfo {
                offset,
                name: CIStr::new(name),
                ..ColumnInfo::default()
            })
        };
        let c0 = mk_col(0, "a");
        let c1 = mk_col(1, "b");
        let c2 = mk_col(2, "c");
        let tbl = TableInfo {
            columns: Some(vec![Arc::clone(&c0), Arc::clone(&c1), Arc::clone(&c2)]),
            ..TableInfo::default()
        };
        let rows = vec![vec![new_int_datum(10), str_datum("x"), new_int_datum(30)]];

        let full = adjust_columns(
            &rows,
            &[Arc::clone(&c0), Arc::clone(&c1), Arc::clone(&c2)],
            &tbl,
        );
        assert_eq!(full.len(), 1);
        assert_eq!(full[0].len(), 3);

        let proj = adjust_columns(&rows, &[Arc::clone(&c2), Arc::clone(&c0)], &tbl);
        assert_eq!(proj.len(), 1);
        assert_eq!(proj[0][0].get_int64(), 30);
        assert_eq!(proj[0][1].get_int64(), 10);
    }

    #[tokio::test]
    async fn list_schemas_and_tables_by_id_and_partition_id() {
        let t_norm = Arc::new(TableInfo {
            id: 301,
            dbid: 101,
            name: CIStr::new("t_norm"),
            state: StatePublic,
            ..TableInfo::default()
        });
        let t_local = Arc::new(TableInfo {
            id: 302,
            dbid: 101,
            name: CIStr::new("t_local"),
            state: StatePublic,
            temp_table_type: TempTableLocal,
            ..TableInfo::default()
        });
        let t_part = Arc::new(TableInfo {
            id: 303,
            dbid: 102,
            name: CIStr::new("t_part"),
            state: StatePublic,
            partition: Some(Box::new(PartitionInfo {
                enable: true,
                definitions: Some(vec![PartitionDefinition {
                    id: 9001,
                    name: CIStr::new("p0"),
                    ..PartitionDefinition::default()
                }]),
                ..PartitionInfo::default()
            })),
            ..TableInfo::default()
        });

        let mut db1 = DBInfo {
            id: 101,
            name: CIStr::new("db1"),
            state: StatePublic,
            ..DBInfo::default()
        };
        db1.deprecated.tables = Some(vec![t_norm, t_local]);
        let mut db2 = DBInfo {
            id: 102,
            name: CIStr::new("db2"),
            state: StatePublic,
            ..DBInfo::default()
        };
        db2.deprecated.tables = Some(vec![t_part]);

        let mut b = new_builder(None, None, new_data());
        b.init_with_db_infos(vec![db2, db1], vec![], vec![], 1)
            .await
            .unwrap();
        let is = Arc::new(b.build(u64::MAX).await);

        // By table_id: skips TempTableLocal (302) and invalid IDs, sorts by (schema.L, table.L).
        let mut ex_tbl = InfoSchemaTablesExtractor::new();
        ex_tbl.base.col_predicates.insert(
            TidbTableID.to_owned(),
            ["301", "302", "303", "not_a_num"]
                .into_iter()
                .map(str::to_owned)
                .collect::<BTreeSet<_>>(),
        );
        let (schemas, tables) = list_schemas_and_tables(&ex_tbl.base, &is).await.unwrap();
        assert_eq!(
            schemas.iter().map(|s| s.o.as_str()).collect::<Vec<_>>(),
            vec!["db1", "db2"]
        );
        assert_eq!(
            tables.iter().map(|t| t.name.o.as_str()).collect::<Vec<_>>(),
            vec!["t_norm", "t_part"]
        );

        // By partition_id: resolves owning table t_part (303) from partition 9001.
        let mut ex_part = InfoSchemaPartitionsExtractor::new();
        ex_part.base.col_predicates.insert(
            TidbPartitionID.to_owned(),
            ["9001".to_owned()].into_iter().collect::<BTreeSet<_>>(),
        );
        let (schemas, tables) = list_schemas_and_tables(&ex_part.base, &is).await.unwrap();
        assert_eq!(schemas.len(), 1);
        assert_eq!(schemas[0].o, "db2");
        assert_eq!(tables[0].id, 303);
    }

    #[tokio::test]
    async fn retriever_batches_over_1024_rows() {
        let mut dbs = Vec::with_capacity(1100);
        for i in 0..1100i64 {
            dbs.push(DBInfo {
                id: 1000 + i,
                name: CIStr::new(&format!("batch_db_{i:04}")),
                state: StatePublic,
                ..DBInfo::default()
            });
        }
        let mut b = new_builder(None, None, new_data());
        b.init_with_db_infos(dbs, vec![], vec![], 1).await.unwrap();
        let is = Arc::new(b.build(u64::MAX).await);

        let tbl = is
            .table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new(TableSchemata),
            )
            .await
            .unwrap();
        let meta = Arc::clone(tbl.meta());
        let cols = meta.columns.clone().unwrap();
        let mut ex = InfoSchemaSchemataExtractor::new();
        ex.base.cols_regexp.insert(
            "schema_name".to_owned(),
            vec![tidb_base::gostd::regexp::Regexp::compile(b"(?i)^batch_db_").unwrap()],
        );
        let mut r = MemTableRetriever::new(
            meta,
            cols,
            Some(Box::new(ex)),
            is,
            None,
            Vec::new(),
            None,
            tidb_base::gostd::time::utc(),
            None,
            false,
            None,
        );

        let b1 = r.retrieve().await.unwrap();
        assert_eq!(b1.len(), MAX_RETRIEVE_COUNT);
        let b2 = r.retrieve().await.unwrap();
        assert_eq!(b2.len(), 1100 - MAX_RETRIEVE_COUNT);
        let b3 = r.retrieve().await.unwrap();
        assert!(b3.is_empty());
    }

    #[tokio::test]
    async fn r94_find_schemas_for_tables_preserves_schema_pairing_over_12_tables() {
        // 5 schemas x 3 partitioned tables = 15 tables (> 12, exceeding Go pdqsort's
        // insertionSort threshold where Go v8.5.8 findSchemasForTables scrambles TABLE_SCHEMA).
        let schema_names = ["db_e", "db_b", "db_d", "db_a", "db_c"];
        let mut dbs = Vec::with_capacity(schema_names.len());
        let mut expected_by_tid = std::collections::HashMap::new();
        let mut tid_preds = BTreeSet::new();
        let mut pid_preds = BTreeSet::new();
        for (si, sname) in schema_names.iter().enumerate() {
            let db_id = 200 + si as i64;
            let mut tables = Vec::with_capacity(3);
            for ti in 1..=3i64 {
                let tid = 1000 + (si as i64) * 10 + ti;
                let pid = 5000 + (si as i64) * 10 + ti;
                let tname = format!("t_{sname}_{ti}");
                expected_by_tid.insert(tid, ((*sname).to_owned(), tname.clone()));
                tid_preds.insert(tid.to_string());
                pid_preds.insert(pid.to_string());
                tables.push(Arc::new(TableInfo {
                    id: tid,
                    dbid: db_id,
                    name: CIStr::new(&tname),
                    state: StatePublic,
                    partition: Some(Box::new(PartitionInfo {
                        enable: true,
                        definitions: Some(vec![PartitionDefinition {
                            id: pid,
                            name: CIStr::new("p0"),
                            ..PartitionDefinition::default()
                        }]),
                        ..PartitionInfo::default()
                    })),
                    ..TableInfo::default()
                }));
            }
            let mut db = DBInfo {
                id: db_id,
                name: CIStr::new(sname),
                state: StatePublic,
                ..DBInfo::default()
            };
            db.deprecated.tables = Some(tables);
            dbs.push(db);
        }

        let mut b = new_builder(None, None, new_data());
        b.init_with_db_infos(dbs, vec![], vec![], 1).await.unwrap();
        let is = Arc::new(b.build(u64::MAX).await);

        let verify_all_15 = |schemas: &[CIStr], tables: &[Arc<TableInfo>]| {
            assert_eq!(schemas.len(), 15);
            assert_eq!(tables.len(), 15);
            let mut prev_key: Option<(&str, &str)> = None;
            for (sch, tbl) in schemas.iter().zip(tables.iter()) {
                let (exp_sch, exp_tbl) = &expected_by_tid[&tbl.id];
                assert_eq!(
                    sch.o.as_str(),
                    exp_sch.as_str(),
                    "schema mismatch for {}",
                    tbl.name.o
                );
                assert_eq!(tbl.name.o.as_str(), exp_tbl.as_str());
                let key = (sch.l.as_str(), tbl.name.l.as_str());
                if let Some(p) = prev_key {
                    assert!(
                        p < key,
                        "expected strictly sorted (schema, table): {p:?} < {key:?}"
                    );
                }
                prev_key = Some(key);
            }
        };

        // 1. INFORMATION_SCHEMA.TABLES via tidb_table_id IN (...15 IDs...)
        let mut ex_tbl = InfoSchemaTablesExtractor::new();
        ex_tbl
            .base
            .col_predicates
            .insert(TidbTableID.to_owned(), tid_preds);
        let (schemas, tables) = list_schemas_and_tables(&ex_tbl.base, &is).await.unwrap();
        verify_all_15(&schemas, &tables);

        // 2. INFORMATION_SCHEMA.PARTITIONS via tidb_partition_id IN (...15 IDs...)
        let mut ex_part = InfoSchemaPartitionsExtractor::new();
        ex_part
            .base
            .col_predicates
            .insert(TidbPartitionID.to_owned(), pid_preds);
        let (schemas, tables) = list_schemas_and_tables(&ex_part.base, &is).await.unwrap();
        verify_all_15(&schemas, &tables);
    }

    #[tokio::test]
    async fn partitions_inconsistent_columns_error_checked_after_partition_filter() {
        let bad_part_tbl = Arc::new(TableInfo {
            id: 401,
            dbid: 101,
            name: CIStr::new("t_bad_part"),
            state: StatePublic,
            columns: Some(vec![Arc::new(ColumnInfo {
                id: 1,
                offset: 0,
                name: CIStr::new("c1"),
                state: StatePublic,
                field_type: tidb_types::field_type::new_field_type(mysql::TypeLong),
                ..ColumnInfo::default()
            })]),
            partition: Some(Box::new(PartitionInfo {
                enable: true,
                type_: tidb_parser::model::PartitionTypeHash,
                expr: "c1".to_owned(),
                columns: Some(vec![CIStr::new("c1")]),
                definitions: Some(vec![PartitionDefinition {
                    id: 9401,
                    name: CIStr::new("p0"),
                    ..PartitionDefinition::default()
                }]),
                ..PartitionInfo::default()
            })),
            ..TableInfo::default()
        });
        let mut db = DBInfo {
            id: 101,
            name: CIStr::new("db_part_err"),
            state: StatePublic,
            ..DBInfo::default()
        };
        db.deprecated.tables = Some(vec![bad_part_tbl]);
        let mut b = new_builder(None, None, new_data());
        b.init_with_db_infos(vec![db], vec![], vec![], 1)
            .await
            .unwrap();
        let is = Arc::new(b.build(u64::MAX).await);

        let part_meta = is
            .table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new(TablePartitions),
            )
            .await
            .unwrap();
        let meta = Arc::clone(part_meta.meta());
        let cols = meta.columns.clone().unwrap();

        // Filtered out by partition_name -> must NOT return the inconsistent-type error.
        let mut ex_miss = InfoSchemaPartitionsExtractor::new();
        ex_miss.base.col_predicates.insert(
            "table_schema".to_owned(),
            ["db_part_err".to_owned()].into_iter().collect(),
        );
        ex_miss.base.col_predicates.insert(
            "partition_name".to_owned(),
            ["p_other".to_owned()].into_iter().collect(),
        );
        let mut r_miss = MemTableRetriever::new(
            Arc::clone(&meta),
            cols.clone(),
            Some(Box::new(ex_miss)),
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            tidb_base::gostd::time::utc(),
            None,
            false,
            None,
        );
        assert!(r_miss.retrieve().await.unwrap().is_empty());

        // Matching partition -> returns the exact Go inconsistent-type error.
        let mut ex_hit = InfoSchemaPartitionsExtractor::new();
        ex_hit.base.col_predicates.insert(
            "table_schema".to_owned(),
            ["db_part_err".to_owned()].into_iter().collect(),
        );
        ex_hit.base.col_predicates.insert(
            "partition_name".to_owned(),
            ["p0".to_owned()].into_iter().collect(),
        );
        let mut r_hit = MemTableRetriever::new(
            meta,
            cols,
            Some(Box::new(ex_hit)),
            is,
            None,
            Vec::new(),
            None,
            tidb_base::gostd::time::utc(),
            None,
            false,
            None,
        );
        let err = r_hit.retrieve().await.unwrap_err().to_string();
        assert!(
            err.contains("Inconsistent partition type, have type HASH, but with COLUMNS > 0 (1)"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn columns_view_expansion_uses_latest_domain_infoschema_not_txn_snapshot() {
        use tidb_model::ViewInfo;
        use tidb_parser::model::AlgorithmUndefined;

        let mk_col = |id: i64, offset: isize, name: &str, tp: u8| {
            Arc::new(ColumnInfo {
                id,
                offset,
                name: CIStr::new(name),
                state: StatePublic,
                field_type: tidb_types::field_type::new_field_type(tp),
                ..ColumnInfo::default()
            })
        };

        let mk_view = || {
            Arc::new(TableInfo {
                id: 502,
                dbid: 101,
                name: CIStr::new("v_concurrent"),
                state: StatePublic,
                view: Some(Box::new(ViewInfo {
                    algorithm: AlgorithmUndefined,
                    select_stmt: "SELECT `id`, `val` FROM `db_v`.`t_base`".to_owned(),
                    cols: Some(vec![CIStr::new("id"), CIStr::new("val")]),
                    ..ViewInfo::default()
                })),
                columns: Some(vec![
                    mk_col(1, 0, "id", mysql::TypeNull),
                    mk_col(2, 1, "val", mysql::TypeNull),
                ]),
                ..TableInfo::default()
            })
        };

        // Older txn snapshot: t_base.id is INT, t_base.val is INT.
        let mut db_old = DBInfo {
            id: 101,
            name: CIStr::new("db_v"),
            state: StatePublic,
            ..DBInfo::default()
        };
        db_old.deprecated.tables = Some(vec![
            Arc::new(TableInfo {
                id: 501,
                dbid: 101,
                name: CIStr::new("t_base"),
                state: StatePublic,
                columns: Some(vec![
                    mk_col(1, 0, "id", mysql::TypeLong),
                    mk_col(2, 1, "val", mysql::TypeLong),
                ]),
                ..TableInfo::default()
            }),
            mk_view(),
        ]);
        let mut b_old = new_builder(None, None, new_data());
        b_old
            .init_with_db_infos(vec![db_old], vec![], vec![], 1)
            .await
            .unwrap();
        let txn_is = Arc::new(b_old.build(1).await);

        // Newer domain InfoSchema after concurrent DDL: t_base.id is BIGINT, t_base.val is VARCHAR(16).
        let mut ft_vc = tidb_types::field_type::new_field_type(mysql::TypeVarchar);
        ft_vc.set_flen(16);
        ft_vc.set_charset("utf8mb4");
        ft_vc.set_collate("utf8mb4_bin");
        let mut db_new = DBInfo {
            id: 101,
            name: CIStr::new("db_v"),
            state: StatePublic,
            ..DBInfo::default()
        };
        db_new.deprecated.tables = Some(vec![
            Arc::new(TableInfo {
                id: 501,
                dbid: 101,
                name: CIStr::new("t_base"),
                state: StatePublic,
                columns: Some(vec![
                    mk_col(1, 0, "id", mysql::TypeLonglong),
                    Arc::new(ColumnInfo {
                        id: 2,
                        offset: 1,
                        name: CIStr::new("val"),
                        state: StatePublic,
                        field_type: ft_vc,
                        ..ColumnInfo::default()
                    }),
                ]),
                ..TableInfo::default()
            }),
            mk_view(),
        ]);
        let mut b_new = new_builder(None, None, new_data());
        b_new
            .init_with_db_infos(vec![db_new], vec![], vec![], 2)
            .await
            .unwrap();
        let domain_is = Arc::new(b_new.build(2).await);

        let cols_tbl = txn_is
            .table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new(tidb_infoschema::memtables::TableColumns),
            )
            .await
            .unwrap();
        let meta = Arc::clone(cols_tbl.meta());
        let cols = meta.columns.clone().unwrap();

        let mut ex = InfoSchemaColumnsExtractor::new();
        ex.base.col_predicates.insert(
            "table_schema".to_owned(),
            ["db_v".to_owned()].into_iter().collect(),
        );
        ex.base.col_predicates.insert(
            "table_name".to_owned(),
            ["v_concurrent".to_owned()].into_iter().collect(),
        );

        let expr_ctx = es::new_expr_context(Vec::new());
        let mut retriever = HugeMemTableRetriever::build(
            meta,
            cols,
            Some(Box::new(ex)),
            txn_is,
            domain_is,
            None,
            Vec::new(),
            expr_ctx,
            tidb_base::gostd::time::utc(),
            ParseOptions::default(),
        )
        .await
        .unwrap();

        let exec_ctx = ExecCtx::new(Arc::new(tidb_sessionctx::stmtctx::new_stmt_ctx()));
        let rows = retriever.retrieve(&exec_ctx).unwrap();
        assert_eq!(rows.len(), 2);
        // Column 7 is DATA_TYPE: must reflect domain_is (bigint, varchar), not txn_is (int, int).
        assert_eq!(rows[0][3].get_string(), b"id");
        assert_eq!(rows[0][7].get_string(), b"bigint");
        assert_eq!(rows[1][3].get_string(), b"val");
        assert_eq!(rows[1][7].get_string(), b"varchar");
    }

    #[tokio::test]
    async fn columns_preflight_ignores_non_blocked_default_error_and_propagates_d092() {
        use tidb_base::gostd::json::Value;
        use tidb_model::AnyValue;

        // 1. Non-expression TIMESTAMP with invalid default value: get_col_default_value returns
        // a non-blocked parse error, which Go ignores (falling back to raw default string).
        let bad_lit_col = Arc::new(ColumnInfo {
            id: 1,
            offset: 0,
            name: CIStr::new("c_bad_ts"),
            state: StatePublic,
            field_type: tidb_types::field_type::new_field_type(mysql::TypeTimestamp),
            default_value: AnyValue::Value(Value::String("not-a-timestamp".to_owned())),
            default_is_expr: false,
            ..ColumnInfo::default()
        });
        // 2. Expression TIMESTAMP with non-CURRENT_TIMESTAMP default: preflight propagates blocked-by:D09.2.
        let expr_ts_col = Arc::new(ColumnInfo {
            id: 2,
            offset: 1,
            name: CIStr::new("c_expr_ts"),
            state: StatePublic,
            field_type: tidb_types::field_type::new_field_type(mysql::TypeTimestamp),
            default_value: AnyValue::Value(Value::String("now()".to_owned())),
            default_is_expr: true,
            ..ColumnInfo::default()
        });

        let mut db = DBInfo {
            id: 101,
            name: CIStr::new("db_pf"),
            state: StatePublic,
            ..DBInfo::default()
        };
        db.deprecated.tables = Some(vec![
            Arc::new(TableInfo {
                id: 601,
                dbid: 101,
                name: CIStr::new("t_pf_lit"),
                state: StatePublic,
                columns: Some(vec![bad_lit_col]),
                ..TableInfo::default()
            }),
            Arc::new(TableInfo {
                id: 602,
                dbid: 101,
                name: CIStr::new("t_pf_expr"),
                state: StatePublic,
                columns: Some(vec![expr_ts_col]),
                ..TableInfo::default()
            }),
        ]);
        let mut b = new_builder(None, None, new_data());
        b.init_with_db_infos(vec![db], vec![], vec![], 1)
            .await
            .unwrap();
        let is = Arc::new(b.build(1).await);

        let cols_tbl = is
            .table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new(tidb_infoschema::memtables::TableColumns),
            )
            .await
            .unwrap();
        let meta = Arc::clone(cols_tbl.meta());
        let cols = meta.columns.clone().unwrap();

        // Selecting t_pf_lit succeeds and preserves the raw default string.
        let mut ex_lit = InfoSchemaColumnsExtractor::new();
        ex_lit.base.col_predicates.insert(
            "table_schema".to_owned(),
            ["db_pf".to_owned()].into_iter().collect(),
        );
        ex_lit.base.col_predicates.insert(
            "table_name".to_owned(),
            ["t_pf_lit".to_owned()].into_iter().collect(),
        );
        let mut r = HugeMemTableRetriever::build(
            Arc::clone(&meta),
            cols.clone(),
            Some(Box::new(ex_lit)),
            Arc::clone(&is),
            Arc::clone(&is),
            None,
            Vec::new(),
            es::new_expr_context(Vec::new()),
            tidb_base::gostd::time::utc(),
            ParseOptions::default(),
        )
        .await
        .unwrap();
        let exec_ctx = ExecCtx::new(Arc::new(tidb_sessionctx::stmtctx::new_stmt_ctx()));
        let rows = r.retrieve(&exec_ctx).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][3].get_string(), b"c_bad_ts");
        assert_eq!(rows[0][5].get_string(), b"not-a-timestamp");

        // Selecting t_pf_expr evaluates the `now()` expression default via D09.2
        // `eval_simple_ast` (no longer blocked).
        tidb_planner::register_expression_hooks();
        let mut ex_expr = InfoSchemaColumnsExtractor::new();
        ex_expr.base.col_predicates.insert(
            "table_schema".to_owned(),
            ["db_pf".to_owned()].into_iter().collect(),
        );
        ex_expr.base.col_predicates.insert(
            "table_name".to_owned(),
            ["t_pf_expr".to_owned()].into_iter().collect(),
        );
        let mut r_expr = HugeMemTableRetriever::build(
            meta,
            cols,
            Some(Box::new(ex_expr)),
            Arc::clone(&is),
            is,
            None,
            Vec::new(),
            es::new_expr_context(Vec::new()),
            tidb_base::gostd::time::utc(),
            ParseOptions::default(),
        )
        .await
        .expect("t_pf_expr should build cleanly with D09.2 eval_simple_ast");
        let rows_expr = r_expr.retrieve(&exec_ctx).unwrap();
        assert_eq!(rows_expr.len(), 1);
        assert_eq!(rows_expr[0][3].get_string(), b"c_expr_ts");
        assert!(
            !rows_expr[0][5].is_null(),
            "expected evaluated timestamp default for c_expr_ts"
        );
    }

    #[tokio::test]
    async fn sm1_static_and_session_tables_and_memory_tracker() {
        let mut b = new_builder(None, None, new_data());
        b.init_with_db_infos(vec![], vec![], vec![], 1)
            .await
            .unwrap();
        let is = Arc::new(b.build(u64::MAX).await);
        let parent_tracker = tidb_memory::tracker::new_tracker(-1, -1);

        // 1. ENGINES
        let eng_tbl = is
            .table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new("ENGINES"),
            )
            .await
            .unwrap();
        let eng_meta = Arc::clone(eng_tbl.meta());
        let eng_cols = eng_meta.columns.clone().unwrap();
        let trk = tidb_memory::tracker::new_tracker(1, -1);
        trk.attach_to(&parent_tracker).unwrap();
        let mut r = MemTableRetriever::new(
            eng_meta,
            eng_cols,
            None,
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            tidb_base::gostd::time::utc(),
            Some(Arc::clone(&trk)),
            false,
            None,
        );
        let rows = r.retrieve().await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0].get_string(), b"InnoDB");
        assert_eq!(rows[0][1].get_string(), b"DEFAULT");
        assert_eq!(rows[0][3].get_string(), b"YES");
        assert_eq!(rows[0][4].get_string(), b"YES");
        assert_eq!(rows[0][5].get_string(), b"YES");
        assert!(trk.bytes_consumed() > 0, "tail flush must record memory");

        // 2. CHARACTER_SETS
        let cs_tbl = is
            .table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new("CHARACTER_SETS"),
            )
            .await
            .unwrap();
        let cs_meta = Arc::clone(cs_tbl.meta());
        let cs_cols = cs_meta.columns.clone().unwrap();
        let mut r = MemTableRetriever::new(
            cs_meta,
            cs_cols,
            None,
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            tidb_base::gostd::time::utc(),
            None,
            false,
            None,
        );
        let cs_rows = r.retrieve().await.unwrap();
        assert_eq!(cs_rows.len(), 6);
        assert!(
            cs_rows
                .iter()
                .any(|row| row[0].get_string() == b"utf8mb4" && row[3].get_int64() == 4)
        );

        // 3. COLLATIONS & COLLATION_CHARACTER_SET_APPLICABILITY
        let coll_tbl = is
            .table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new("COLLATIONS"),
            )
            .await
            .unwrap();
        let coll_meta = Arc::clone(coll_tbl.meta());
        let coll_cols = coll_meta.columns.clone().unwrap();
        let mut r = MemTableRetriever::new(
            coll_meta,
            coll_cols,
            None,
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            tidb_base::gostd::time::utc(),
            None,
            false,
            None,
        );
        let coll_rows = r.retrieve().await.unwrap();
        assert_eq!(coll_rows.len(), 13);
        assert!(coll_rows.iter().all(|row| row[4].get_string() == b"Yes"));

        let app_tbl = is
            .table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new("COLLATION_CHARACTER_SET_APPLICABILITY"),
            )
            .await
            .unwrap();
        let app_meta = Arc::clone(app_tbl.meta());
        let app_cols = app_meta.columns.clone().unwrap();
        let mut r = MemTableRetriever::new(
            app_meta,
            app_cols,
            None,
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            tidb_base::gostd::time::utc(),
            None,
            false,
            None,
        );
        let app_rows = r.retrieve().await.unwrap();
        assert_eq!(app_rows.len(), coll_rows.len());

        // 4. PROFILING (OFF -> 0 rows, ON -> 1 pseudo row with decimal zeros)
        let prof_tbl = is
            .table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new("PROFILING"),
            )
            .await
            .unwrap();
        let prof_meta = Arc::clone(prof_tbl.meta());
        let prof_cols = prof_meta.columns.clone().unwrap();
        let mut r_off = MemTableRetriever::new(
            Arc::clone(&prof_meta),
            prof_cols.clone(),
            None,
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            tidb_base::gostd::time::utc(),
            None,
            false,
            None,
        );
        assert!(r_off.retrieve().await.unwrap().is_empty());

        let mut r_on = MemTableRetriever::new(
            prof_meta,
            prof_cols,
            None,
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            tidb_base::gostd::time::utc(),
            None,
            true,
            None,
        );
        let prof_rows = r_on.retrieve().await.unwrap();
        assert_eq!(prof_rows.len(), 1);
        assert_eq!(prof_rows[0].len(), 18);
        assert_eq!(prof_rows[0][0].get_int64(), 0);
        assert_eq!(prof_rows[0][3].get_mysql_decimal().to_string(), b"0");
        assert_eq!(prof_rows[0][4].get_mysql_decimal().to_string(), b"0");
        assert_eq!(prof_rows[0][5].get_mysql_decimal().to_string(), b"0");

        // 5. VARIABLES_INFO (including GlobalSystemVariableInitialValue, integer MIN/MAX, ENUM, IS_NOOP, user == None)
        let prev_ext_ts = tidb_sessionctx::variable::hook_state::GetExternalTimestamp
            .read()
            .clone();
        *tidb_sessionctx::variable::hook_state::GetExternalTimestamp.write() =
            Some(Arc::new(|| Ok(0)));
        let mut vars = SessionVars::new(Box::new(NoopGlobalVarAccessor));
        assert!(vars.user.is_none());
        let vi_rows_tikv = build_variables_info_rows_with_store(&mut vars, "tikv", false, true);
        let vi_rows_uni = build_variables_info_rows_with_store(&mut vars, "unistore", false, true);
        *tidb_sessionctx::variable::hook_state::GetExternalTimestamp.write() = prev_ext_ts;

        assert_eq!(vi_rows_tikv.len(), get_sys_vars().count());
        let find_var = |rows: &[Vec<Datum>], name: &str| {
            rows.iter()
                .find(|row| row[0].get_string() == name.as_bytes())
                .cloned()
                .unwrap_or_else(|| panic!("missing variable {name}"))
        };
        // GlobalSystemVariableInitialValue overrides
        assert_eq!(
            find_var(&vi_rows_tikv, "tidb_enable_async_commit")[2].get_string(),
            b"ON"
        );
        assert_eq!(
            find_var(&vi_rows_uni, "tidb_enable_async_commit")[2].get_string(),
            b"OFF"
        );
        assert_eq!(
            find_var(&vi_rows_tikv, "tidb_row_format_version")[2].get_string(),
            b"2"
        );
        assert_eq!(
            find_var(&vi_rows_tikv, "tidb_row_format_version")[4].get_int64(),
            1
        );
        assert_eq!(
            find_var(&vi_rows_tikv, "tidb_row_format_version")[5].get_uint64(),
            2
        );
        assert_eq!(
            find_var(&vi_rows_tikv, "tidb_txn_assertion_level")[2].get_string(),
            b"FAST"
        );
        assert_eq!(
            find_var(&vi_rows_tikv, "tidb_txn_assertion_level")[6].get_string(),
            b"OFF,FAST,STRICT"
        );
        assert!(find_var(&vi_rows_tikv, "tidb_txn_assertion_level")[4].is_null());
        assert_eq!(find_var(&vi_rows_tikv, "profiling")[7].get_string(), b"YES");
        assert_eq!(
            find_var(&vi_rows_tikv, "tidb_opt_correlation_threshold")[4].get_int64(),
            0
        );
        assert_eq!(
            find_var(&vi_rows_tikv, "tidb_opt_correlation_threshold")[5].get_uint64(),
            1
        );

        // 6. record_memory_consume 1024-row batch threshold + tail flush
        let vi_tbl = is
            .table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new("VARIABLES_INFO"),
            )
            .await
            .unwrap();
        let vi_meta = Arc::clone(vi_tbl.meta());
        let vi_cols = vi_meta.columns.clone().unwrap();
        let trk_batch = tidb_memory::tracker::new_tracker(2, -1);
        let synthetic_rows = vec![vec![str_datum("a"); 8]; 1030];
        let mut r_vi = MemTableRetriever::new(
            vi_meta,
            vi_cols,
            None,
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            tidb_base::gostd::time::utc(),
            Some(Arc::clone(&trk_batch)),
            false,
            Some(synthetic_rows),
        );
        let first_batch = r_vi.retrieve().await.unwrap();
        assert_eq!(first_batch.len(), 1024);
        let second_batch = r_vi.retrieve().await.unwrap();
        assert_eq!(second_batch.len(), 6);
        assert!(r_vi.retrieve().await.unwrap().is_empty());
        assert!(trk_batch.bytes_consumed() > 0);
        assert_eq!(r_vi.acc_mem_record_cnt, 0);
        assert_eq!(r_vi.acc_mem_per_batch, 0);
    }

    #[tokio::test]
    async fn sm2_keywords_matches_go_count_reserved_and_order() {
        let mut b = new_builder(None, None, new_data());
        b.init_with_db_infos(vec![], vec![], vec![], 1)
            .await
            .unwrap();
        let is = Arc::new(b.build(u64::MAX).await);
        let kw_tbl = is
            .table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new("KEYWORDS"),
            )
            .await
            .unwrap();
        let meta = Arc::clone(kw_tbl.meta());
        let cols = meta.columns.clone().unwrap();
        let trk = tidb_memory::tracker::new_tracker(3, -1);
        let mut r = MemTableRetriever::new(
            meta,
            cols,
            None,
            is,
            None,
            Vec::new(),
            None,
            tidb_base::gostd::time::utc(),
            Some(Arc::clone(&trk)),
            false,
            None,
        );
        let rows = r.retrieve().await.unwrap();
        assert_eq!(rows.len(), 662);
        let reserved_cnt = rows.iter().filter(|row| row[1].get_int64() == 1).count();
        assert_eq!(reserved_cnt, 233);
        assert_eq!(rows[0][0].get_string(), b"ADD");
        assert_eq!(rows[0][1].get_int64(), 1);
        assert!(
            rows.iter()
                .any(|row| row[0].get_string() == b"SELECT" && row[1].get_int64() == 1)
        );
        assert!(
            rows.iter()
                .any(|row| row[0].get_string() == b"ACCOUNT" && row[1].get_int64() == 0)
        );
        assert!(trk.bytes_consumed() > 0);
    }

    #[tokio::test]
    async fn sm3_schema_meta_tables_extractors_and_privs() {
        use tidb_model::{
            ConstraintInfo, FKInfo, IndexInfo, PlacementSettings, PolicyInfo, SequenceInfo,
            StateDeleteOnly, ViewInfo,
        };
        use tidb_parser::auth::UserIdentity;
        use tidb_parser::model::{CheckOptionCascaded, SecurityDefiner};

        let mut base_tbl = TableInfo {
            id: 501,
            name: CIStr::new("t_meta"),
            state: StatePublic,
            pk_is_handle: true,
            indices: Some(vec![
                Arc::new(IndexInfo {
                    id: 1,
                    name: CIStr::new("u_a"),
                    unique: true,
                    state: StatePublic,
                    ..IndexInfo::default()
                }),
                Arc::new(IndexInfo {
                    id: 2,
                    name: CIStr::new("idx_plain"),
                    unique: false,
                    state: StatePublic,
                    ..IndexInfo::default()
                }),
            ]),
            foreign_keys: Some(vec![FKInfo {
                id: 1,
                name: CIStr::new("fk_1"),
                state: StatePublic,
                ..FKInfo::default()
            }]),
            constraints: Some(vec![
                ConstraintInfo {
                    id: 1,
                    name: CIStr::new("chk_pub"),
                    expr_string: "`a` > 0".to_owned(),
                    state: StatePublic,
                    ..ConstraintInfo::default()
                },
                ConstraintInfo {
                    id: 2,
                    name: CIStr::new("chk_hidden"),
                    expr_string: "`a` < 10".to_owned(),
                    state: StateDeleteOnly,
                    ..ConstraintInfo::default()
                },
            ]),
            ..TableInfo::default()
        };
        base_tbl.dbid = 500;

        let view_tbl = TableInfo {
            id: 502,
            dbid: 500,
            name: CIStr::new("v_meta"),
            state: StatePublic,
            charset: String::new(),
            collate: String::new(),
            view: Some(Box::new(ViewInfo {
                select_stmt: "SELECT 1".to_owned(),
                check_option: CheckOptionCascaded,
                definer: Some(Box::new(UserIdentity {
                    username: "root".to_owned(),
                    hostname: "%".to_owned(),
                    ..UserIdentity::default()
                })),
                security: SecurityDefiner,
                ..ViewInfo::default()
            })),
            ..TableInfo::default()
        };

        let seq_tbl = TableInfo {
            id: 503,
            dbid: 500,
            name: CIStr::new("s_meta"),
            state: StatePublic,
            sequence: Some(Box::new(SequenceInfo {
                start: 10,
                cache: true,
                cycle: false,
                min_value: 1,
                max_value: 9999,
                increment: 2,
                cache_value: 100,
                comment: "seq_note".to_owned(),
            })),
            ..TableInfo::default()
        };

        let mut db = DBInfo {
            id: 500,
            name: CIStr::new("db_sm3"),
            state: StatePublic,
            ..DBInfo::default()
        };
        db.deprecated.tables = Some(vec![
            Arc::new(base_tbl),
            Arc::new(view_tbl),
            Arc::new(seq_tbl),
        ]);

        let policies = vec![
            PolicyInfo {
                id: 701,
                name: CIStr::new("p_default_followers"),
                state: StatePublic,
                placement_settings: Some(Box::new(PlacementSettings {
                    primary_region: "us-east-1".to_owned(),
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
                    followers: 4,
                    ..PlacementSettings::default()
                })),
            },
        ];

        let mut b = new_builder(None, None, new_data());
        b.init_with_db_infos(vec![db], policies, vec![], 1)
            .await
            .unwrap();
        let is = Arc::new(b.build(u64::MAX).await);

        let fetch = |name: &'static str, ex: Option<Box<dyn MemTablePredicateExtractor>>| {
            let is = Arc::clone(&is);
            async move {
                let tbl = is
                    .table_by_name(
                        Ctx::background(),
                        &CIStr::new("information_schema"),
                        &CIStr::new(name),
                    )
                    .await
                    .unwrap();
                let meta = Arc::clone(tbl.meta());
                let cols = meta.columns.clone().unwrap();
                let mut r = MemTableRetriever::new(
                    meta,
                    cols,
                    ex,
                    is,
                    None,
                    Vec::new(),
                    None,
                    tidb_base::gostd::time::utc(),
                    None,
                    false,
                    None,
                );
                r.retrieve().await.unwrap()
            }
        };

        // VIEWS: empty charset/collation fall back to defaults
        let views = fetch("VIEWS", Some(Box::new(InfoSchemaViewsExtractor::new()))).await;
        assert_eq!(views.len(), 1);
        assert_eq!(views[0][2].get_string(), b"v_meta");
        assert_eq!(views[0][4].get_string(), b"CASCADED");
        assert_eq!(views[0][5].get_string(), b"NO");
        assert_eq!(views[0][6].get_string(), b"root@%");
        assert_eq!(views[0][8].get_string(), mysql::DefaultCharset.as_bytes());
        assert_eq!(
            views[0][9].get_string(),
            mysql::DefaultCollationName.as_bytes()
        );

        // SEQUENCES
        let seqs = fetch(
            "SEQUENCES",
            Some(Box::new(InfoSchemaSequenceExtractor::new())),
        )
        .await;
        assert_eq!(seqs.len(), 1);
        assert_eq!(seqs[0][2].get_string(), b"s_meta");
        assert_eq!(seqs[0][3].get_int64(), 1);
        assert_eq!(seqs[0][4].get_int64(), 100);
        assert_eq!(seqs[0][6].get_int64(), 2);
        assert_eq!(seqs[0][10].get_string(), b"seq_note");

        // TABLE_CONSTRAINTS (PRIMARY + UNIQUE + FOREIGN KEY, excludes plain index & CHECK)
        let mut tc_ex = InfoSchemaTableConstraintsExtractor::new();
        tc_ex.base.col_predicates.insert(
            "table_schema".to_owned(),
            ["db_sm3".to_owned()].into_iter().collect(),
        );
        let tc = fetch("TABLE_CONSTRAINTS", Some(Box::new(tc_ex))).await;
        assert_eq!(tc.len(), 3);
        let tc_pairs: Vec<(Vec<u8>, Vec<u8>)> = tc
            .iter()
            .map(|r| (r[2].get_string().to_vec(), r[5].get_string().to_vec()))
            .collect();
        assert_eq!(
            tc_pairs,
            vec![
                (b"PRIMARY".to_vec(), b"PRIMARY KEY".to_vec()),
                (b"u_a".to_vec(), b"UNIQUE".to_vec()),
                (b"fk_1".to_vec(), b"FOREIGN KEY".to_vec()),
            ]
        );

        // CHECK_CONSTRAINTS & TIDB_CHECK_CONSTRAINTS (only StatePublic, wrapped in parens)
        let cc = fetch(
            "CHECK_CONSTRAINTS",
            Some(Box::new(InfoSchemaCheckConstraintsExtractor::new())),
        )
        .await;
        assert_eq!(cc.len(), 1);
        assert_eq!(cc[0][2].get_string(), b"chk_pub");
        assert_eq!(cc[0][3].get_string(), b"(`a` > 0)");

        let tcc = fetch(
            "TIDB_CHECK_CONSTRAINTS",
            Some(Box::new(InfoSchemaTiDBCheckConstraintsExtractor::new())),
        )
        .await;
        assert_eq!(tcc.len(), 1);
        assert_eq!(tcc[0][4].get_string(), b"t_meta");
        assert_eq!(tcc[0][5].get_int64(), 501);

        // PLACEMENT_POLICIES (followers == 0 defaults to 2)
        let pp = fetch("PLACEMENT_POLICIES", None).await;
        assert_eq!(pp.len(), 2);
        assert_eq!(pp[0][0].get_int64(), 701);
        assert_eq!(pp[0][2].get_string(), b"p_default_followers");
        assert_eq!(pp[0][10].get_uint64(), 2);
        assert_eq!(pp[0][11].get_uint64(), 1);
        assert_eq!(pp[1][10].get_uint64(), 4);
    }

    #[tokio::test]
    async fn deadlocks_retriever_privilege_wait_chain_key_decode_and_batching() {
        use crate::deadlock_history::{DeadlockRecord, GlobalDeadlockHistory, WaitChainItem};
        use tidb_kv::key::{Handle, IntHandle};
        use tidb_tablecodec::tablecodec as tc;

        // Build an InfoSchemaV2 with db `test_dl` (id=50) and table `t_dl` (id=500).
        let data = new_data();
        let mut b = new_builder(None, None, data);
        let tbl_meta = Arc::new(TableInfo {
            id: 500,
            dbid: 50,
            name: CIStr::new("t_dl"),
            state: StatePublic,
            ..TableInfo::default()
        });
        let mut db = DBInfo {
            id: 50,
            name: CIStr::new("test_dl"),
            state: StatePublic,
            ..DBInfo::default()
        };
        db.deprecated.tables = Some(vec![Arc::clone(&tbl_meta)]);
        b.init_with_db_infos(vec![db], vec![], vec![], 1)
            .await
            .unwrap();
        let is = Arc::new(b.build(u64::MAX).await);

        let dl_tbl_ref = is
            .table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new("DEADLOCKS"),
            )
            .await
            .unwrap();
        let dl_tbl = Arc::clone(dl_tbl_ref.meta());
        let cols = dl_tbl.columns.as_ref().unwrap().clone();

        let _obs = crate::testutil::ObserveGlobalsFixture::acquire().await;
        // 1. Without PROCESS privilege: retrieve() fails with 1227.
        let mut r_nopriv =
            DeadlocksTableRetriever::new(Arc::clone(&dl_tbl), cols.clone(), Arc::clone(&is), false);
        let err = r_nopriv.retrieve().await.unwrap_err();
        assert!(
            err.to_string().contains("1227") && err.to_string().contains("PROCESS"),
            "expected 1227 PROCESS error, got {err}"
        );

        // 2. Populate GlobalDeadlockHistory with an empty-WaitChain record + a 2-item WaitChain record.
        GlobalDeadlockHistory.clear();
        GlobalDeadlockHistory.resize(8);
        GlobalDeadlockHistory.push(DeadlockRecord {
            occur_time: tidb_base::gostd::time::unix(1_700_000_000, 0),
            wait_chain: Vec::new(),
            id: 0,
            is_retryable: false,
        });
        let rec_key = tc::encode_row_key(500, &Handle::Int(IntHandle(42)).encoded()).0;
        GlobalDeadlockHistory.push(DeadlockRecord {
            occur_time: tidb_base::gostd::time::unix(1_700_000_001, 500_000_000),
            wait_chain: vec![
                WaitChainItem {
                    sql_digest: "missing_digest_rl4".to_string(),
                    key: rec_key.clone(),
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
            is_retryable: true,
        });

        let mut r_priv =
            DeadlocksTableRetriever::new(Arc::clone(&dl_tbl), cols, Arc::clone(&is), true);
        // Set batch_size = 1 to exercise multi-batch pagination + nextIndexPair.
        r_priv.batch_size = 1;
        let b1 = r_priv.retrieve().await.unwrap();
        assert_eq!(b1.len(), 1);
        assert_eq!(b1[0][2].get_int64(), 1); // RETRYABLE
        assert_eq!(b1[0][3].get_uint64(), 1001); // TRY_LOCK_TRX_ID
        assert_eq!(b1[0][4].get_string(), b"missing_digest_rl4"); // CURRENT_SQL_DIGEST
        assert!(b1[0][5].is_null()); // CURRENT_SQL_DIGEST_TEXT miss -> NULL
        assert!(!b1[0][6].is_null()); // KEY uppercase hex
        let key_info_str = std::str::from_utf8(b1[0][7].get_string()).unwrap();
        assert_eq!(
            key_info_str,
            r#"{"db_name":"test_dl","table_name":"t_dl","handle_type":"int","handle_value":"42","db_id":50,"table_id":500}"#
        );
        assert_eq!(b1[0][8].get_uint64(), 1002); // TRX_HOLDING_LOCK

        let b2 = r_priv.retrieve().await.unwrap();
        assert_eq!(b2.len(), 1);
        assert_eq!(b2[0][3].get_uint64(), 1002);
        assert!(b2[0][4].is_null());
        assert!(b2[0][6].is_null());
        assert!(b2[0][7].is_null());
        assert_eq!(b2[0][8].get_uint64(), 1001);

        let b3 = r_priv.retrieve().await.unwrap();
        assert!(b3.is_empty());

        GlobalDeadlockHistory.clear();
        GlobalDeadlockHistory.resize(0);
    }

    #[tokio::test]
    async fn csd1_metric_tables_and_servers_info_retrievers() {
        let mut builder = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
        builder
            .init_with_db_infos(Vec::new(), Vec::new(), Vec::new(), 1)
            .await
            .unwrap();
        let is = Arc::new(builder.build(u64::MAX).await);

        // 1. METRICS_TABLES: sorted rows matching METRIC_TABLE_MAP.
        let metric_tbl = is
            .table_by_name_resident(
                &CIStr::new("INFORMATION_SCHEMA"),
                &CIStr::new(TableMetricTables),
            )
            .unwrap()
            .expect("METRICS_TABLES registered");
        let metric_meta = Arc::clone(metric_tbl.meta());
        let metric_cols: Vec<Arc<ColumnInfo>> =
            metric_meta.columns.as_deref().unwrap_or(&[]).to_vec();
        let mut metric_ret = MemTableRetriever::new(
            metric_meta,
            metric_cols,
            None,
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            gotime::utc(),
            None,
            false,
            None,
        );
        let metric_rows = metric_ret.retrieve().await.unwrap();
        assert_eq!(metric_rows.len(), METRIC_TABLE_MAP.len());
        assert_eq!(metric_rows[0][0].get_string(), b"abnormal_stores");
        assert_eq!(metric_rows[0][2].get_string(), b"instance,type");
        assert_eq!(metric_rows[0][3].get_float64(), 0.0);
        let wal_dur = metric_rows
            .iter()
            .find(|r| r[0].get_string() == b"etcd_wal_fsync_duration")
            .expect("etcd_wal_fsync_duration present");
        assert_eq!(wal_dur[3].get_float64(), 0.99);
        assert!(metric_ret.retrieve().await.unwrap().is_empty());

        // 2. TIDB_SERVERS_INFO: sorted by ddl_id, formatted sorted labels, int ports.
        let srv_tbl = is
            .table_by_name_resident(
                &CIStr::new("INFORMATION_SCHEMA"),
                &CIStr::new(TableTiDBServersInfo),
            )
            .unwrap()
            .expect("TIDB_SERVERS_INFO registered");
        let srv_meta = Arc::clone(srv_tbl.meta());
        let srv_cols: Vec<Arc<ColumnInfo>> = srv_meta.columns.as_deref().unwrap_or(&[]).to_vec();
        let mut labels_b = BTreeMap::new();
        labels_b.insert("zone".to_owned(), "us-east".to_owned());
        labels_b.insert("role".to_owned(), "read-only".to_owned());
        let precomputed = build_servers_info_rows(
            vec![
                crate::glue::ServerInfoEntry {
                    ddl_id: "node-b".to_owned(),
                    ip: "10.0.0.2".to_owned(),
                    port: 4001,
                    status_port: 10081,
                    lease: "45s".to_owned(),
                    version: "8.5.8".to_owned(),
                    git_hash: "abc123".to_owned(),
                    labels: labels_b,
                    ..crate::glue::ServerInfoEntry::default()
                },
                crate::glue::ServerInfoEntry {
                    ddl_id: "node-a".to_owned(),
                    ip: "10.0.0.1".to_owned(),
                    port: 4000,
                    status_port: 10080,
                    lease: "45s".to_owned(),
                    version: "8.5.8".to_owned(),
                    git_hash: "def456".to_owned(),
                    labels: BTreeMap::new(),
                    ..crate::glue::ServerInfoEntry::default()
                },
            ],
            false,
        );
        let mut srv_ret = MemTableRetriever::new(
            srv_meta,
            srv_cols,
            None,
            is,
            None,
            Vec::new(),
            None,
            gotime::utc(),
            None,
            false,
            Some(precomputed),
        );
        let srv_rows = srv_ret.retrieve().await.unwrap();
        assert_eq!(srv_rows.len(), 2);
        assert_eq!(srv_rows[0][0].get_string(), b"node-a");
        assert_eq!(srv_rows[0][1].get_string(), b"10.0.0.1");
        assert_eq!(srv_rows[0][2].get_int64(), 4000);
        assert_eq!(srv_rows[0][3].get_int64(), 10080);
        assert_eq!(srv_rows[0][7].get_string(), b"");
        assert_eq!(srv_rows[1][0].get_string(), b"node-b");
        assert_eq!(srv_rows[1][2].get_int64(), 4001);
        assert_eq!(srv_rows[1][7].get_string(), b"role=read-only,zone=us-east");
        assert!(srv_ret.retrieve().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn csd2a_tikv_store_and_region_status_retrievers() {
        use std::time::Duration;
        use tidb_kv::diag::{
            DiagHttpResponse, DiagLockWaitEntry, DiagLogStream, DiagPdMembers, DiagRegionInfo,
            DiagResourceGroup, DiagSearchLogRequest, DiagServerInfoItem, DiagStorage,
            DiagStoreMeta,
        };
        use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
        use tidb_kv::version::Version;
        use tidb_model::{DBInfo, PartitionDefinition, PartitionInfo};

        struct MockDiagStore {
            responses: HashMap<String, DiagHttpResponse>,
            expose_diag: bool,
        }

        impl DiagStorage for MockDiagStore {
            fn get_all_stores(&self, _: bool) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_cached_tikv_stores(&self) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_store(&self, _: u64) -> KvFuture<'_, DiagStoreMeta> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn get_region_by_id(&self, _: u64) -> KvFuture<'_, Option<DiagRegionInfo>> {
                Box::pin(async { Ok(None) })
            }
            fn get_members(&self) -> KvFuture<'_, DiagPdMembers> {
                Box::pin(async { Ok(DiagPdMembers::default()) })
            }
            fn pd_http_urls(&self) -> KvFuture<'_, Vec<String>> {
                Box::pin(async { Ok(vec!["http://127.0.0.1:2379".to_owned()]) })
            }
            fn pd_http_get<'a>(
                &'a self,
                path: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                let resp = self
                    .responses
                    .get(path)
                    .cloned()
                    .unwrap_or(DiagHttpResponse {
                        status: 404,
                        body: format!("missing mock path: {path}").into_bytes(),
                    });
                Box::pin(async move { Ok(resp) })
            }
            fn http_get_node<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn list_resource_groups(&self) -> KvFuture<'_, Vec<DiagResourceGroup>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_lock_wait_info<'a>(
                &'a self,
                _: &'a str,
                _: Duration,
            ) -> KvFuture<'a, Vec<DiagLockWaitEntry>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_ti_flash_system_table<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: Duration,
            ) -> KvFuture<'a, Vec<u8>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn fetch_server_info<'a>(
                &'a self,
                _: &'a str,
                _: i32,
                _: Duration,
            ) -> KvFuture<'a, Vec<DiagServerInfoItem>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn search_log<'a>(
                &'a self,
                _: &'a str,
                _: DiagSearchLogRequest,
            ) -> KvFuture<'a, DiagLogStream> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
        }

        impl Storage for MockDiagStore {
            fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
                unimplemented!("unused")
            }
            fn get_client(&self) -> Arc<dyn Client> {
                unimplemented!("unused")
            }
            fn close(&self) -> Result<(), Error> {
                Ok(())
            }
            fn uuid(&self) -> String {
                "mock-csd2a".to_owned()
            }
            fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
                Box::pin(async { Ok(Version { ver: 1 }) })
            }
            fn name(&self) -> String {
                "mock-csd2a".to_owned()
            }
            fn describe(&self) -> String {
                "mock-csd2a".to_owned()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
            fn diag_storage(&self) -> Option<&dyn DiagStorage> {
                self.expose_diag.then_some(self as &dyn DiagStorage)
            }
        }

        let t1 = Arc::new(TableInfo {
            id: 100,
            name: CIStr::new("t1"),
            state: StatePublic,
            ..TableInfo::default()
        });
        let p0 = PartitionDefinition {
            id: 201,
            name: CIStr::new("p0"),
            ..PartitionDefinition::default()
        };
        let p1 = PartitionDefinition {
            id: 202,
            name: CIStr::new("p1"),
            ..PartitionDefinition::default()
        };
        let t_part = Arc::new(TableInfo {
            id: 200,
            name: CIStr::new("tp"),
            state: StatePublic,
            partition: Some(Box::new(PartitionInfo {
                enable: true,
                definitions: Some(vec![p0.clone(), p1.clone()]),
                ..PartitionInfo::default()
            })),
            ..TableInfo::default()
        });
        let mut db = DBInfo {
            id: 1,
            name: CIStr::new("test"),
            state: StatePublic,
            ..DBInfo::default()
        };
        db.deprecated.tables = Some(vec![Arc::clone(&t1), Arc::clone(&t_part)]);

        let mut builder = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
        builder
            .init_with_db_infos(vec![db.clone()], Vec::new(), Vec::new(), 1)
            .await
            .unwrap();
        let is = Arc::new(builder.build(u64::MAX).await);

        let db_arc = Arc::new(db);
        let t1_range = tidb_store::driver::helper::new_table_with_key_range(
            Arc::clone(&db_arc),
            Arc::clone(&t1),
        );
        let phys_hex_range = |phys_id: i64| -> (String, String) {
            let (sk_raw, ek_raw) = tidb_tablecodec::tablecodec::get_table_handle_key_range(phys_id);
            let mut enc_sk = Vec::new();
            tidb_codec::bytes::encode_bytes(&mut enc_sk, &sk_raw);
            let mut enc_ek = Vec::new();
            tidb_codec::bytes::encode_bytes(&mut enc_ek, &ek_raw);
            let to_hex = |b: &[u8]| -> String {
                let mut s = String::with_capacity(b.len() * 2);
                for &byte in b {
                    use std::fmt::Write as _;
                    let _ = write!(s, "{byte:02X}");
                }
                s
            };
            (to_hex(&enc_sk), to_hex(&enc_ek))
        };
        let (p0_sk, p0_ek) = phys_hex_range(201);
        let (p1_sk, p1_ek) = phys_hex_range(202);
        let stores_json = serde_json::json!({
            "count": 2,
            "stores": [
                {
                    "store": {
                        "id": 1,
                        "address": "127.0.0.1:20160",
                        "state": 0,
                        "state_name": "Up",
                        "labels": null,
                        "version": "8.5.8"
                    },
                    "status": {
                        "capacity": "100GiB",
                        "available": "90GiB",
                        "leader_count": 5,
                        "leader_weight": 1.0,
                        "leader_score": 5.0,
                        "leader_size": 10,
                        "region_count": 7,
                        "region_weight": 1.0,
                        "region_score": 7.0,
                        "region_size": 14,
                        "start_ts": "2026-12-18T01:02:03Z",
                        "last_heartbeat_ts": "2026-12-18T04:05:06+08:00",
                        "uptime": "3h"
                    }
                },
                {
                    "store": {
                        "id": 2,
                        "address": "127.0.0.1:20161",
                        "state": 0,
                        "state_name": "Up",
                        "labels": [{"key": "zone", "value": "z1"}],
                        "version": "8.5.8"
                    },
                    "status": {
                        "capacity": "100GiB",
                        "available": "80GiB",
                        "start_ts": "2026-12-18T00:00:00Z",
                        "last_heartbeat_ts": "2026-12-18T00:00:01Z",
                        "uptime": "1s"
                    }
                }
            ]
        });
        let regions_json = serde_json::json!({
            "count": 2,
            "regions": [
                {
                    "id": 10,
                    "start_key": "",
                    "end_key": "00",
                    "epoch": {"conf_ver": 1, "version": 2},
                    "written_bytes": 11,
                    "read_bytes": 22,
                    "approximate_size": 3,
                    "approximate_keys": 4,
                    "replication_status": {"state": "SYNC", "state_id": 7}
                },
                {
                    "id": 20,
                    "start_key": t1_range.get_start_key(),
                    "end_key": t1_range.get_end_key(),
                    "epoch": {"conf_ver": 3, "version": 4},
                    "written_bytes": 55,
                    "read_bytes": 66,
                    "approximate_size": 7,
                    "approximate_keys": 8
                }
            ]
        });

        let mut responses = HashMap::new();
        responses.insert(
            "/pd/api/v1/stores".to_owned(),
            DiagHttpResponse {
                status: 200,
                body: serde_json::to_vec(&stores_json).unwrap(),
            },
        );
        responses.insert(
            "/pd/api/v1/regions".to_owned(),
            DiagHttpResponse {
                status: 200,
                body: serde_json::to_vec(&regions_json).unwrap(),
            },
        );
        // Register per-table/partition PD HTTP key-range lookup endpoints.
        let register_single_table_range =
            |responses: &mut HashMap<String, DiagHttpResponse>,
             phys_id: i64,
             region_id: i64,
             reg_sk_hex: &str,
             reg_ek_hex: &str| {
                let (sk_raw, ek_raw) =
                    tidb_tablecodec::tablecodec::get_table_handle_key_range(phys_id);
                let mut enc_sk = Vec::new();
                tidb_codec::bytes::encode_bytes(&mut enc_sk, &sk_raw);
                let mut enc_ek = Vec::new();
                tidb_codec::bytes::encode_bytes(&mut enc_ek, &ek_raw);
                let sk_esc = String::from_utf8_lossy(&tidb_base::gostd::url::query_escape(&enc_sk))
                    .into_owned();
                let ek_esc = String::from_utf8_lossy(&tidb_base::gostd::url::query_escape(&enc_ek))
                    .into_owned();
                let region_val = serde_json::json!({
                    "id": region_id,
                    "start_key": reg_sk_hex,
                    "end_key": reg_ek_hex,
                    "epoch": {"conf_ver": 1, "version": 1},
                    "written_bytes": 1,
                    "read_bytes": 2,
                    "approximate_size": 3,
                    "approximate_keys": 4
                });
                responses.insert(
                    format!("/pd/api/v1/region/key/{sk_esc}"),
                    DiagHttpResponse {
                        status: 200,
                        body: serde_json::to_vec(&region_val).unwrap(),
                    },
                );
                responses.insert(
                    format!("/pd/api/v1/region/key/{ek_esc}"),
                    DiagHttpResponse {
                        status: 200,
                        body: serde_json::to_vec(&region_val).unwrap(),
                    },
                );
                let decoded_sk = decode_hex_key(reg_sk_hex).unwrap();
                let decoded_ek = decode_hex_key(reg_ek_hex).unwrap();
                let range_sk_esc =
                    String::from_utf8_lossy(&tidb_base::gostd::url::query_escape(&decoded_sk))
                        .into_owned();
                let range_ek_esc =
                    String::from_utf8_lossy(&tidb_base::gostd::url::query_escape(&decoded_ek))
                        .into_owned();
                responses.insert(
                    format!(
                        "/pd/api/v1/regions/key?key={range_sk_esc}&end_key={range_ek_esc}&limit=-1"
                    ),
                    DiagHttpResponse {
                        status: 200,
                        body: serde_json::to_vec(&serde_json::json!({
                            "count": 1,
                            "regions": [region_val],
                        }))
                        .unwrap(),
                    },
                );
            };
        register_single_table_range(
            &mut responses,
            100,
            20,
            t1_range.get_start_key(),
            t1_range.get_end_key(),
        );
        register_single_table_range(&mut responses, 201, 30, &p0_sk, &p0_ek);
        register_single_table_range(&mut responses, 202, 31, &p1_sk, &p1_ek);
        let store: Arc<dyn Storage> = Arc::new(MockDiagStore {
            responses,
            expose_diag: true,
        });

        // 1. TIKV_STORE_STATUS
        let st_tbl = is
            .table_by_name_resident(
                &CIStr::new("INFORMATION_SCHEMA"),
                &CIStr::new(TableTiKVStoreStatus),
            )
            .unwrap()
            .expect("TIKV_STORE_STATUS registered");
        let st_meta = Arc::clone(st_tbl.meta());
        let st_cols = st_meta.columns.as_deref().unwrap_or(&[]).to_vec();
        let mut st_ret = MemTableRetriever::new(
            Arc::clone(&st_meta),
            st_cols.clone(),
            None,
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            gotime::utc(),
            None,
            false,
            None,
        )
        .with_storage(Some(Arc::clone(&store)), Some(Arc::clone(&is)));
        let st_rows = st_ret.retrieve().await.unwrap();
        assert_eq!(st_rows.len(), 2);
        assert_eq!(st_rows[0][0].get_int64(), 1);
        assert_eq!(st_rows[0][4].get_mysql_json().to_string(), "null");
        assert_eq!(
            st_rows[0][16].get_mysql_time().string(),
            b"2026-12-18 01:02:03"
        );
        assert_eq!(
            st_rows[0][17].get_mysql_time().string(),
            b"2026-12-18 04:05:06"
        );
        assert_eq!(
            st_rows[1][4].get_mysql_json().to_string(),
            r#"[{"key": "zone", "value": "z1"}]"#
        );

        // Non-TiKV storage returns exact Go error message.
        let mut st_no_tikv = MemTableRetriever::new(
            st_meta,
            st_cols,
            None,
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            gotime::utc(),
            None,
            false,
            None,
        );
        assert_eq!(
            st_no_tikv.retrieve().await.unwrap_err().to_string(),
            "Information about TiKV store status can be gotten only when the storage is TiKV"
        );

        // 2. TIKV_REGION_STATUS (full scan + non-TiKV error + privilege filter)
        let rg_tbl = is
            .table_by_name_resident(
                &CIStr::new("INFORMATION_SCHEMA"),
                &CIStr::new(TableTiKVRegionStatus),
            )
            .unwrap()
            .expect("TIKV_REGION_STATUS registered");
        let rg_meta = Arc::clone(rg_tbl.meta());
        let rg_cols = rg_meta.columns.as_deref().unwrap_or(&[]).to_vec();
        let mut rg_ret = MemTableRetriever::new(
            Arc::clone(&rg_meta),
            rg_cols.clone(),
            None,
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            gotime::utc(),
            None,
            false,
            None,
        )
        .with_storage(Some(Arc::clone(&store)), Some(Arc::clone(&is)));
        let rg_rows = rg_ret.retrieve().await.unwrap();
        assert_eq!(rg_rows.len(), 2);
        assert_eq!(rg_rows[0][0].get_int64(), 10);
        assert!(rg_rows[0][3].is_null());
        assert_eq!(rg_rows[0][6].get_int64(), 0);
        assert_eq!(rg_rows[0][9].get_int64(), 0);
        assert_eq!(rg_rows[0][18].get_string(), b"SYNC");
        assert_eq!(rg_rows[0][19].get_int64(), 7);
        assert_eq!(rg_rows[1][0].get_int64(), 20);
        assert_eq!(rg_rows[1][3].get_int64(), 100);
        assert_eq!(rg_rows[1][4].get_string(), b"test");
        assert_eq!(rg_rows[1][5].get_string(), b"t1");
        assert_eq!(rg_rows[1][14].get_uint64(), 55);
        assert!(rg_rows[1][18].is_null());

        // Non-TiKV storage error on TIKV_REGION_STATUS.
        let mut rg_no_tikv = MemTableRetriever::new(
            Arc::clone(&rg_meta),
            rg_cols.clone(),
            None,
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            gotime::utc(),
            None,
            false,
            None,
        );
        assert_eq!(
            rg_no_tikv.retrieve().await.unwrap_err().to_string(),
            "Information about TiKV region status can be gotten only when the storage is TiKV"
        );

        // Privilege filtering: user without privileges on test.t1 still sees unmapped region 10.
        struct DenyT1Priv;
        impl PrivilegeManager for DenyT1Priv {
            fn request_verification(
                &self,
                _: &[tidb_parser::auth::RoleIdentity],
                db: &str,
                table: &str,
                _: &str,
                _: tidb_base::mysql::PrivilegeType,
            ) -> bool {
                !(db == "test" && table == "t1")
            }
            fn request_verification_with_user(
                &self,
                db: &str,
                table: &str,
                _: &str,
                _: tidb_base::mysql::PrivilegeType,
                _: Option<&tidb_parser::auth::UserIdentity>,
            ) -> bool {
                !(db == "test" && table == "t1")
            }
            fn request_dynamic_verification(
                &self,
                _: &[tidb_parser::auth::RoleIdentity],
                _: &str,
                _: bool,
            ) -> bool {
                false
            }
            fn request_dynamic_verification_with_user(
                &self,
                _: &str,
                _: bool,
                _: Option<&tidb_parser::auth::UserIdentity>,
            ) -> bool {
                false
            }
            fn db_is_visible(&self, _: &[tidb_parser::auth::RoleIdentity], _: &str) -> bool {
                true
            }
        }
        let mut rg_priv = MemTableRetriever::new(
            Arc::clone(&rg_meta),
            rg_cols.clone(),
            None,
            Arc::clone(&is),
            Some(Arc::new(DenyT1Priv)),
            Vec::new(),
            None,
            gotime::utc(),
            None,
            false,
            None,
        )
        .with_storage(Some(Arc::clone(&store)), Some(Arc::clone(&is)));
        let priv_rows = rg_priv.retrieve().await.unwrap();
        assert_eq!(priv_rows.len(), 1);
        assert_eq!(priv_rows[0][0].get_int64(), 10);

        // Helper to build a TiKVRegionStatusExtractor populated with TABLE_ID IN (...).
        let build_tid_extractor = |table_ids: &[i64]| -> Box<dyn MemTablePredicateExtractor> {
            use tidb_expression::ast_funcs as ast;
            use tidb_expression::scalar_function::new_function;
            use tidb_expression::{Column, Constant, Expr, ExprRef, new_schema};
            use tidb_planner::PlanCtx;
            use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};
            use tidb_types::field_name::FieldName;
            struct Csd2aTestAcc;
            impl GlobalVarAccessor for Csd2aTestAcc {
                fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
                    Ok(String::new())
                }
                fn set_global_sys_var_only(
                    &mut self,
                    _: &str,
                    _: &str,
                    _: bool,
                ) -> Result<(), Error> {
                    Ok(())
                }
                fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
                    Ok(String::new())
                }
                fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
                    Ok(())
                }
            }
            let mut vars = SessionVars::new(Box::new(Csd2aTestAcc));
            let ctx = PlanCtx::new(
                &mut vars,
                tidb_sessionctx::exprstatic::new_expr_context(vec![]),
            );
            let bctx = tidb_sessionctx::exprstatic::new_expr_context(vec![]);
            let ft = tidb_types::field_type::new_field_type(mysql::TypeLonglong);
            let col: ExprRef = Arc::new(Expr::Column(Column {
                unique_id: 1,
                ret_type: Arc::new(ft.clone()),
                ..Column::default()
            }));
            let schema = new_schema(vec![Arc::new(Column {
                unique_id: 1,
                ret_type: Arc::new(ft.clone()),
                ..Column::default()
            })]);
            let names = vec![Arc::new(FieldName {
                col_name: CIStr::new("TABLE_ID"),
                ..FieldName::default()
            })];
            let mut args = vec![col];
            for &id in table_ids {
                args.push(Arc::new(Expr::Constant(Constant::new(
                    new_int_datum(id),
                    ft.clone(),
                ))));
            }
            let pred = new_function(
                &*bctx,
                ast::In,
                tidb_types::field_type::new_field_type(mysql::TypeTiny),
                args,
            )
            .unwrap();
            let mut ex = TiKVRegionStatusExtractor::default();
            let rem = ex.extract(&ctx, &schema, &names, vec![pred]).unwrap();
            assert!(rem.is_empty());
            Box::new(ex)
        };

        // 3. WHERE TABLE_ID IN (100, 9999): skips missing 9999, fetches t1 (region 20).
        let mut rg_t1_miss = MemTableRetriever::new(
            Arc::clone(&rg_meta),
            rg_cols.clone(),
            Some(build_tid_extractor(&[100, 9999])),
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            gotime::utc(),
            None,
            false,
            None,
        )
        .with_storage(Some(Arc::clone(&store)), Some(Arc::clone(&is)));
        let t1_miss_rows = rg_t1_miss.retrieve().await.unwrap();
        assert_eq!(t1_miss_rows.len(), 1);
        assert_eq!(t1_miss_rows[0][0].get_int64(), 20);
        assert_eq!(t1_miss_rows[0][3].get_int64(), 100);
        assert_eq!(t1_miss_rows[0][9].get_int64(), 0);

        // 4. WHERE TABLE_ID = 9999 (all missing) -> 0 rows.
        let mut rg_all_miss = MemTableRetriever::new(
            Arc::clone(&rg_meta),
            rg_cols.clone(),
            Some(build_tid_extractor(&[9999])),
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            gotime::utc(),
            None,
            false,
            None,
        )
        .with_storage(Some(Arc::clone(&store)), Some(Arc::clone(&is)));
        assert!(rg_all_miss.retrieve().await.unwrap().is_empty());

        // 5. WHERE TABLE_ID = 200 (partitioned table tp: merges p0=201 & p1=202).
        let mut rg_part = MemTableRetriever::new(
            rg_meta,
            rg_cols,
            Some(build_tid_extractor(&[200])),
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            gotime::utc(),
            None,
            false,
            None,
        )
        .with_storage(Some(store), Some(is));
        let part_rows = rg_part.retrieve().await.unwrap();
        assert_eq!(part_rows.len(), 2);
        assert_eq!(part_rows[0][0].get_int64(), 30);
        assert_eq!(part_rows[0][3].get_int64(), 200);
        assert_eq!(part_rows[0][5].get_string(), b"tp");
        assert_eq!(part_rows[0][9].get_int64(), 1);
        assert_eq!(part_rows[0][10].get_int64(), 201);
        assert_eq!(part_rows[0][11].get_string(), b"p0");
        assert_eq!(part_rows[1][0].get_int64(), 31);
        assert_eq!(part_rows[1][3].get_int64(), 200);
        assert_eq!(part_rows[1][9].get_int64(), 1);
        assert_eq!(part_rows[1][10].get_int64(), 202);
        assert_eq!(part_rows[1][11].get_string(), b"p1");
    }

    #[tokio::test]
    async fn csd6_cluster_info_retriever_priv_and_rows() {
        use std::time::Duration;
        use tidb_kv::diag::{
            DiagHttpResponse, DiagLockWaitEntry, DiagLogStream, DiagPdMembers, DiagRegionInfo,
            DiagResourceGroup, DiagSearchLogRequest, DiagServerInfoItem, DiagStorage,
            DiagStoreLabel, DiagStoreMeta,
        };
        use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
        use tidb_kv::version::Version;

        struct DenyAllPriv;
        impl PrivilegeManager for DenyAllPriv {
            fn request_verification(
                &self,
                _: &[RoleIdentity],
                _: &str,
                _: &str,
                _: &str,
                _: mysql::PrivilegeType,
            ) -> bool {
                false
            }
            fn request_verification_with_user(
                &self,
                _: &str,
                _: &str,
                _: &str,
                _: mysql::PrivilegeType,
                _: Option<&UserIdentity>,
            ) -> bool {
                false
            }
            fn request_dynamic_verification(&self, _: &[RoleIdentity], _: &str, _: bool) -> bool {
                false
            }
            fn request_dynamic_verification_with_user(
                &self,
                _: &str,
                _: bool,
                _: Option<&UserIdentity>,
            ) -> bool {
                false
            }
            fn db_is_visible(&self, _: &[RoleIdentity], _: &str) -> bool {
                true
            }
        }

        struct ClusterInfoMockStore;
        impl DiagStorage for ClusterInfoMockStore {
            fn get_all_stores(&self, _: bool) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async {
                    Ok(vec![DiagStoreMeta {
                        id: 2,
                        address: "10.0.0.4:3930".to_owned(),
                        status_address: "10.0.0.4:20292".to_owned(),
                        state: 0,
                        version: "v8.5.8".to_owned(),
                        git_hash: "tfhash".to_owned(),
                        start_timestamp: 1700000000,
                        labels: vec![
                            DiagStoreLabel {
                                key: "engine".to_owned(),
                                value: "tiflash".to_owned(),
                            },
                            DiagStoreLabel {
                                key: "engine_role".to_owned(),
                                value: "write".to_owned(),
                            },
                        ],
                        ..DiagStoreMeta::default()
                    }])
                })
            }
            fn get_cached_tikv_stores(&self) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_store(&self, _: u64) -> KvFuture<'_, DiagStoreMeta> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn get_region_by_id(&self, _: u64) -> KvFuture<'_, Option<DiagRegionInfo>> {
                Box::pin(async { Ok(None) })
            }
            fn get_members(&self) -> KvFuture<'_, DiagPdMembers> {
                Box::pin(async { Ok(DiagPdMembers::default()) })
            }
            fn pd_http_urls(&self) -> KvFuture<'_, Vec<String>> {
                Box::pin(async { Ok(vec!["http://10.0.0.2:2379".to_owned()]) })
            }
            fn pd_http_get<'a>(
                &'a self,
                _: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn http_get_node<'a>(
                &'a self,
                _addr: &'a str,
                path: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                let resp = if path == "/pd/api/v1/status" {
                    DiagHttpResponse {
                        status: 200,
                        body: br#"{"version":"v8.5.8","git_hash":"pdhash","start_timestamp":1700000000}"#.to_vec(),
                    }
                } else {
                    DiagHttpResponse {
                        status: 404,
                        body: b"not found".to_vec(),
                    }
                };
                Box::pin(async move { Ok(resp) })
            }
            fn list_resource_groups(&self) -> KvFuture<'_, Vec<DiagResourceGroup>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_lock_wait_info<'a>(
                &'a self,
                _: &'a str,
                _: Duration,
            ) -> KvFuture<'a, Vec<DiagLockWaitEntry>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_ti_flash_system_table<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: Duration,
            ) -> KvFuture<'a, Vec<u8>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn fetch_server_info<'a>(
                &'a self,
                _: &'a str,
                _: i32,
                _: Duration,
            ) -> KvFuture<'a, Vec<DiagServerInfoItem>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn search_log<'a>(
                &'a self,
                _: &'a str,
                _: DiagSearchLogRequest,
            ) -> KvFuture<'a, DiagLogStream> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
        }

        impl Storage for ClusterInfoMockStore {
            fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
                unimplemented!("unused")
            }
            fn get_client(&self) -> Arc<dyn Client> {
                unimplemented!("unused")
            }
            fn close(&self) -> Result<(), Error> {
                Ok(())
            }
            fn uuid(&self) -> String {
                "ci-mock".to_owned()
            }
            fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
                Box::pin(async { Ok(Version { ver: 1 }) })
            }
            fn name(&self) -> String {
                "ci-mock".to_owned()
            }
            fn describe(&self) -> String {
                "ci-mock".to_owned()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
            fn diag_storage(&self) -> Option<&dyn DiagStorage> {
                Some(self)
            }
        }

        let mut builder = new_builder(None, None, new_data());
        builder
            .init_with_db_infos(Vec::new(), Vec::new(), Vec::new(), 1)
            .await
            .unwrap();
        let is = Arc::new(builder.build(u64::MAX).await);
        let tbl = is
            .table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new(TableClusterInfo),
            )
            .await
            .unwrap();
        let meta = Arc::clone(tbl.meta());
        let cols: Vec<Arc<ColumnInfo>> = meta.columns.as_deref().unwrap_or(&[]).to_vec();

        // 1. Missing PROCESS privilege -> 1227.
        let mut denied = MemTableRetriever::new(
            Arc::clone(&meta),
            cols.clone(),
            None,
            Arc::clone(&is),
            Some(Arc::new(DenyAllPriv)),
            Vec::new(),
            None,
            gotime::utc(),
            None,
            false,
            None,
        );
        let err = denied.retrieve().await.unwrap_err();
        assert!(
            err.to_string().contains("PROCESS"),
            "expected PROCESS access denied, got {err}"
        );

        // 2. Authorized query returns tidb + pd + tiflash_write rows.
        let topo = crate::cluster_info::ClusterTopologyInput {
            tidb_nodes: vec![crate::glue::ServerInfoEntry {
                ddl_id: "d1".to_owned(),
                ip: "10.0.0.1".to_owned(),
                port: 4000,
                status_port: 10080,
                version: "8.0.11-TiDB-v8.5.8".to_owned(),
                git_hash: "dbhash".to_owned(),
                start_timestamp: 0,
                server_id: 77,
                ..crate::glue::ServerInfoEntry::default()
            }],
            ..crate::cluster_info::ClusterTopologyInput::default()
        };
        let mut ok_r = MemTableRetriever::new(
            meta,
            cols,
            None,
            is,
            None,
            Vec::new(),
            None,
            gotime::utc(),
            None,
            false,
            None,
        )
        .with_cluster_context(Some(Arc::new(ClusterInfoMockStore)), Some(topo));
        let rows = ok_r.retrieve().await.unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0][0].get_string(), b"tidb");
        assert_eq!(rows[0][3].get_string(), b"8.5.8");
        assert_eq!(rows[0][6].get_string(), b"");
        assert_eq!(rows[0][7].get_int64(), 77);
        assert_eq!(rows[1][0].get_string(), b"pd");
        assert!(!rows[1][6].get_string().is_empty());
        assert_eq!(rows[2][0].get_string(), b"tiflash_write");
        assert!(ok_r.retrieve().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn csd2b_table_storage_stats_retriever_covers_filters_privs_partitions_and_projection() {
        use std::sync::Mutex;
        use std::time::Duration;
        use tidb_kv::diag::{
            DiagHttpResponse, DiagLockWaitEntry, DiagLogStream, DiagPdMembers, DiagRegionInfo,
            DiagResourceGroup, DiagSearchLogRequest, DiagServerInfoItem, DiagStorage,
            DiagStoreMeta,
        };
        use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
        use tidb_kv::version::Version;
        use tidb_privilege::PrivilegeManager;

        struct StatsMockStore {
            responses: HashMap<String, DiagHttpResponse>,
            seen_paths: Mutex<Vec<String>>,
        }

        impl DiagStorage for StatsMockStore {
            fn get_all_stores(&self, _: bool) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_cached_tikv_stores(&self) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_store(&self, _: u64) -> KvFuture<'_, DiagStoreMeta> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn get_region_by_id(&self, _: u64) -> KvFuture<'_, Option<DiagRegionInfo>> {
                Box::pin(async { Ok(None) })
            }
            fn get_members(&self) -> KvFuture<'_, DiagPdMembers> {
                Box::pin(async { Ok(DiagPdMembers::default()) })
            }
            fn pd_http_urls(&self) -> KvFuture<'_, Vec<String>> {
                Box::pin(async { Ok(vec!["http://127.0.0.1:2379".to_owned()]) })
            }
            fn pd_http_get<'a>(
                &'a self,
                path: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                self.seen_paths.lock().unwrap().push(path.to_owned());
                let resp = self
                    .responses
                    .get(path)
                    .cloned()
                    .unwrap_or(DiagHttpResponse {
                        status: 404,
                        body: b"not found".to_vec(),
                    });
                Box::pin(async move { Ok(resp) })
            }
            fn http_get_node<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn list_resource_groups(&self) -> KvFuture<'_, Vec<DiagResourceGroup>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_lock_wait_info<'a>(
                &'a self,
                _: &'a str,
                _: Duration,
            ) -> KvFuture<'a, Vec<DiagLockWaitEntry>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_ti_flash_system_table<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: Duration,
            ) -> KvFuture<'a, Vec<u8>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn fetch_server_info<'a>(
                &'a self,
                _: &'a str,
                _: i32,
                _: Duration,
            ) -> KvFuture<'a, Vec<DiagServerInfoItem>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn search_log<'a>(
                &'a self,
                _: &'a str,
                _: DiagSearchLogRequest,
            ) -> KvFuture<'a, DiagLogStream> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
        }

        impl Storage for StatsMockStore {
            fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
                unimplemented!("unused")
            }
            fn get_client(&self) -> Arc<dyn Client> {
                unimplemented!("unused")
            }
            fn close(&self) -> Result<(), Error> {
                Ok(())
            }
            fn uuid(&self) -> String {
                "stats-mock".to_owned()
            }
            fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
                Box::pin(async { Ok(Version { ver: 1 }) })
            }
            fn name(&self) -> String {
                "stats-mock".to_owned()
            }
            fn describe(&self) -> String {
                "stats-mock".to_owned()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
            fn diag_storage(&self) -> Option<&dyn DiagStorage> {
                Some(self)
            }
        }

        struct AllowOnlyT1Priv;
        impl PrivilegeManager for AllowOnlyT1Priv {
            fn request_verification(
                &self,
                _: &[RoleIdentity],
                db: &str,
                table: &str,
                _: &str,
                _: mysql::PrivilegeType,
            ) -> bool {
                db == "test" && table == "t1"
            }
            fn request_verification_with_user(
                &self,
                db: &str,
                table: &str,
                _: &str,
                _: mysql::PrivilegeType,
                _: Option<&UserIdentity>,
            ) -> bool {
                db == "test" && table == "t1"
            }
            fn request_dynamic_verification(&self, _: &[RoleIdentity], _: &str, _: bool) -> bool {
                false
            }
            fn request_dynamic_verification_with_user(
                &self,
                _: &str,
                _: bool,
                _: Option<&UserIdentity>,
            ) -> bool {
                false
            }
            fn db_is_visible(&self, _: &[RoleIdentity], _: &str) -> bool {
                true
            }
        }

        let t1 = Arc::new(TableInfo {
            id: 100,
            name: CIStr::new("T1"),
            state: StatePublic,
            ..TableInfo::default()
        });
        let tp = Arc::new(TableInfo {
            id: 200,
            name: CIStr::new("tp"),
            state: StatePublic,
            partition: Some(Box::new(PartitionInfo {
                enable: true,
                definitions: Some(vec![
                    PartitionDefinition {
                        id: 201,
                        name: CIStr::new("p0"),
                        ..PartitionDefinition::default()
                    },
                    PartitionDefinition {
                        id: 202,
                        name: CIStr::new("p1"),
                        ..PartitionDefinition::default()
                    },
                ]),
                ..PartitionInfo::default()
            })),
            ..TableInfo::default()
        });
        let t_bad = Arc::new(TableInfo {
            id: 300,
            name: CIStr::new("bad_tbl"),
            state: StatePublic,
            ..TableInfo::default()
        });
        let mut db = DBInfo {
            id: 10,
            name: CIStr::new("test"),
            state: StatePublic,
            ..DBInfo::default()
        };
        db.deprecated.tables = Some(vec![t1, tp, t_bad]);
        let data = new_data();
        let mut builder = new_builder(None, None, Arc::clone(&data));
        builder
            .init_with_db_infos(vec![db], Vec::new(), Vec::new(), 1)
            .await
            .unwrap();
        let is: InfoSchemaRef = Arc::new(builder.build(u64::MAX).await);
        data.record_incompatible_table(tidb_infoschema::infoschema_v2::IncompatibleTableEntry {
            table_id: 300,
            db_name: "test".to_owned(),
            table_name: "bad_tbl".to_owned(),
            version: 6,
            error: "TableInfo version 6 exceeds supported maximum 5".to_owned(),
        });
        let bad_err = is
            .table_by_name(
                Ctx::background(),
                &CIStr::new("test"),
                &CIStr::new("bad_tbl"),
            )
            .await
            .err()
            .expect("incompatible table lookup must fail with 1105");
        assert!(
            is_incompatible_metadata(&bad_err),
            "unexpected err: {bad_err}"
        );
        let meta = Arc::clone(
            is.table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new(tidb_infoschema::memtables::TableStorageStats),
            )
            .await
            .unwrap()
            .meta(),
        );
        let all_cols = meta.columns.clone().unwrap();

        let stats_path = |tid: i64| -> String {
            let start_key = tidb_tablecodec::encode_table_prefix(tid);
            let end_key = start_key.clone().prefix_next();
            let mut sk = Vec::new();
            tidb_codec::bytes::encode_bytes(&mut sk, &start_key);
            let mut ek = Vec::new();
            tidb_codec::bytes::encode_bytes(&mut ek, &end_key);
            let s = String::from_utf8_lossy(&tidb_base::gostd::url::query_escape(&sk)).into_owned();
            let e = String::from_utf8_lossy(&tidb_base::gostd::url::query_escape(&ek)).into_owned();
            format!("/pd/api/v1/stats/region?start_key={s}&end_key={e}")
        };

        let mut responses = HashMap::new();
        responses.insert(
            stats_path(100),
            DiagHttpResponse {
                status: 200,
                body: br#"{"count":2,"empty_count":1,"storage_size":3,"storage_keys":40,"store_peer_count":{"1":2,"2":2}}"#.to_vec(),
            },
        );
        responses.insert(
            stats_path(200),
            DiagHttpResponse {
                status: 200,
                body: br#"{"count":0,"empty_count":0,"storage_size":0,"storage_keys":0}"#.to_vec(),
            },
        );
        responses.insert(
            stats_path(201),
            DiagHttpResponse {
                status: 200,
                body: br#"{"count":1,"empty_count":0,"storage_size":7,"storage_keys":70,"store_peer_count":{"1":3}}"#.to_vec(),
            },
        );
        responses.insert(
            stats_path(202),
            DiagHttpResponse {
                status: 200,
                body: br#"{"count":2,"empty_count":1,"storage_size":8,"storage_keys":80,"store_peer_count":{"1":1,"2":2}}"#.to_vec(),
            },
        );
        let store: Arc<dyn Storage> = Arc::new(StatsMockStore {
            responses,
            seen_paths: Mutex::new(Vec::new()),
        });

        // 1. Missing TABLE_SCHEMA -> exact Go error.
        let mut no_schema = TableStorageStatsRetriever::new(
            Arc::clone(&meta),
            all_cols.clone(),
            TableStorageStatsExtractor::default(),
            Arc::clone(&is),
            None,
            Vec::new(),
            Some(Arc::clone(&store)),
        );
        assert_eq!(
            no_schema.retrieve().await.unwrap_err().to_string(),
            "Please add where clause to filter the column TABLE_SCHEMA. For example, where TABLE_SCHEMA = 'xxx' or where TABLE_SCHEMA in ('xxx', 'yyy')"
        );

        // 2. Non-TiKV storage error.
        let mut no_tikv = TableStorageStatsRetriever::new(
            Arc::clone(&meta),
            all_cols.clone(),
            TableStorageStatsExtractor {
                table_schema: ["test".to_owned()].into_iter().collect(),
                ..TableStorageStatsExtractor::default()
            },
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
        );
        assert_eq!(
            no_tikv.retrieve().await.unwrap_err().to_string(),
            "Information about TiKV region status can be gotten only when the storage is TiKV"
        );

        // 3. MemDB schema filtered out -> 0 rows.
        let mut mem_only = TableStorageStatsRetriever::new(
            Arc::clone(&meta),
            all_cols.clone(),
            TableStorageStatsExtractor {
                table_schema: ["information_schema".to_owned()].into_iter().collect(),
                ..TableStorageStatsExtractor::default()
            },
            Arc::clone(&is),
            None,
            Vec::new(),
            Some(Arc::clone(&store)),
        );
        assert!(mem_only.retrieve().await.unwrap().is_empty());

        // 4. Schema + privilege check: only T1 visible (tp denied).
        let mut priv_r = TableStorageStatsRetriever::new(
            Arc::clone(&meta),
            all_cols.clone(),
            TableStorageStatsExtractor {
                table_schema: ["test".to_owned()].into_iter().collect(),
                ..TableStorageStatsExtractor::default()
            },
            Arc::clone(&is),
            Some(Arc::new(AllowOnlyT1Priv)),
            Vec::new(),
            Some(Arc::clone(&store)),
        );
        let priv_rows = priv_r.retrieve().await.unwrap();
        assert_eq!(priv_rows.len(), 1);
        assert_eq!(priv_rows[0][0].get_string(), b"test");
        assert_eq!(priv_rows[0][1].get_string(), b"T1");
        assert_eq!(priv_rows[0][2].get_int64(), 100);
        assert_eq!(priv_rows[0][3].get_int64(), 4);
        assert_eq!(priv_rows[0][4].get_int64(), 2);
        assert_eq!(priv_rows[0][5].get_int64(), 1);
        assert_eq!(priv_rows[0][6].get_int64(), 3);
        assert_eq!(priv_rows[0][7].get_int64(), 40);
        assert!(priv_r.retrieve().await.unwrap().is_empty());

        // 5. Partitioned table `tp` with output column projection `[TABLE_ID, PEER_COUNT, TABLE_SIZE]`.
        let proj_cols = vec![
            Arc::clone(&all_cols[2]),
            Arc::clone(&all_cols[3]),
            Arc::clone(&all_cols[6]),
        ];
        let mut part_r = TableStorageStatsRetriever::new(
            Arc::clone(&meta),
            proj_cols,
            TableStorageStatsExtractor {
                table_schema: ["test".to_owned()].into_iter().collect(),
                table_name: ["tp".to_owned()].into_iter().collect(),
                ..TableStorageStatsExtractor::default()
            },
            Arc::clone(&is),
            None,
            Vec::new(),
            Some(Arc::clone(&store)),
        );
        let part_rows = part_r.retrieve().await.unwrap();
        assert_eq!(part_rows.len(), 3);
        assert_eq!(
            part_rows
                .iter()
                .map(|r| (r[0].get_int64(), r[1].get_int64(), r[2].get_int64()))
                .collect::<Vec<_>>(),
            vec![(200, 0, 0), (201, 3, 7), (202, 3, 8)]
        );
        assert!(part_r.retrieve().await.unwrap().is_empty());

        // 6. Incompatible table is omitted without failing the query (both named-table
        // and schema-wide scans, matching Go `infoschema_reader.go:2456`).
        let mut bad_only = TableStorageStatsRetriever::new(
            Arc::clone(&meta),
            all_cols.clone(),
            TableStorageStatsExtractor {
                table_schema: ["test".to_owned()].into_iter().collect(),
                table_name: ["bad_tbl".to_owned()].into_iter().collect(),
                ..TableStorageStatsExtractor::default()
            },
            Arc::clone(&is),
            None,
            Vec::new(),
            Some(Arc::clone(&store)),
        );
        assert!(bad_only.retrieve().await.unwrap().is_empty());

        let mut bad_and_good = TableStorageStatsRetriever::new(
            Arc::clone(&meta),
            all_cols.clone(),
            TableStorageStatsExtractor {
                table_schema: ["test".to_owned()].into_iter().collect(),
                table_name: ["T1".to_owned(), "bad_tbl".to_owned()]
                    .into_iter()
                    .collect(),
                ..TableStorageStatsExtractor::default()
            },
            Arc::clone(&is),
            None,
            Vec::new(),
            Some(Arc::clone(&store)),
        );
        let bad_and_good_rows = bad_and_good.retrieve().await.unwrap();
        assert_eq!(bad_and_good_rows.len(), 1);
        assert_eq!(bad_and_good_rows[0][1].get_string(), b"T1");

        let mut all_in_schema = TableStorageStatsRetriever::new(
            meta,
            all_cols,
            TableStorageStatsExtractor {
                table_schema: ["test".to_owned()].into_iter().collect(),
                ..TableStorageStatsExtractor::default()
            },
            is,
            None,
            Vec::new(),
            Some(store),
        );
        let schema_rows = all_in_schema.retrieve().await.unwrap();
        assert_eq!(schema_rows.len(), 4);
        assert!(schema_rows.iter().all(|r| r[1].get_string() != b"bad_tbl"));
    }

    #[tokio::test]
    async fn csd3_analyze_status_attributes_and_resource_groups() {
        use std::sync::Mutex;
        use tidb_infoschema::infoschema_v2::new_data;
        use tidb_kv::diag::{
            DiagBackgroundSettings, DiagHttpResponse, DiagLockWaitEntry, DiagLogStream,
            DiagPdMembers, DiagRegionInfo, DiagResourceGroup, DiagRunawayRule, DiagRunawaySettings,
            DiagRunawayWatch, DiagSearchLogRequest, DiagServerInfoItem, DiagStorage, DiagStoreMeta,
        };
        use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
        use tidb_kv::version::Version;
        use tidb_model::{DBInfo, PartitionDefinition, PartitionInfo};

        struct MockCsd3Store {
            http_responses: Mutex<HashMap<String, Result<DiagHttpResponse, String>>>,
            resource_groups: Mutex<Result<Vec<DiagResourceGroup>, String>>,
        }

        impl DiagStorage for MockCsd3Store {
            fn get_all_stores(&self, _: bool) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_cached_tikv_stores(&self) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_store(&self, _: u64) -> KvFuture<'_, DiagStoreMeta> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn get_region_by_id(&self, _: u64) -> KvFuture<'_, Option<DiagRegionInfo>> {
                Box::pin(async { Ok(None) })
            }
            fn get_members(&self) -> KvFuture<'_, DiagPdMembers> {
                Box::pin(async { Ok(DiagPdMembers::default()) })
            }
            fn pd_http_urls(&self) -> KvFuture<'_, Vec<String>> {
                Box::pin(async { Ok(vec!["http://127.0.0.1:2379".to_owned()]) })
            }
            fn pd_http_get<'a>(
                &'a self,
                path: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: std::time::Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                let res = self
                    .http_responses
                    .lock()
                    .unwrap()
                    .get(path)
                    .cloned()
                    .unwrap_or_else(|| Err(format!("unmocked path: {path}")));
                Box::pin(async move { res.map_err(tidb_base::errors::new) })
            }
            fn http_get_node<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: std::time::Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn list_resource_groups(&self) -> KvFuture<'_, Vec<DiagResourceGroup>> {
                let res = self.resource_groups.lock().unwrap().clone();
                Box::pin(async move { res.map_err(tidb_base::errors::new) })
            }
            fn get_lock_wait_info<'a>(
                &'a self,
                _: &'a str,
                _: std::time::Duration,
            ) -> KvFuture<'a, Vec<DiagLockWaitEntry>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_ti_flash_system_table<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: std::time::Duration,
            ) -> KvFuture<'a, Vec<u8>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn fetch_server_info<'a>(
                &'a self,
                _: &'a str,
                _: i32,
                _: std::time::Duration,
            ) -> KvFuture<'a, Vec<DiagServerInfoItem>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn search_log<'a>(
                &'a self,
                _: &'a str,
                _: DiagSearchLogRequest,
            ) -> KvFuture<'a, DiagLogStream> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
        }

        impl Storage for MockCsd3Store {
            fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
                unimplemented!("unused")
            }
            fn get_client(&self) -> Arc<dyn Client> {
                unimplemented!("unused")
            }
            fn close(&self) -> Result<(), Error> {
                Ok(())
            }
            fn uuid(&self) -> String {
                "mock-csd3".to_owned()
            }
            fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
                Box::pin(async { Ok(Version { ver: 1 }) })
            }
            fn name(&self) -> String {
                "mock-csd3".to_owned()
            }
            fn describe(&self) -> String {
                "mock-csd3".to_owned()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
            fn diag_storage(&self) -> Option<&dyn DiagStorage> {
                Some(self)
            }
        }

        // Build InfoSchema with test.t1 (id=100) and partitioned test.tp (id=200, p0=201).
        let t1 = Arc::new(TableInfo {
            id: 100,
            dbid: 1,
            name: CIStr::new("t1"),
            state: StatePublic,
            ..Default::default()
        });
        let tp = Arc::new(TableInfo {
            id: 200,
            dbid: 1,
            name: CIStr::new("tp"),
            state: StatePublic,
            partition: Some(Box::new(PartitionInfo {
                enable: true,
                definitions: Some(vec![PartitionDefinition {
                    id: 201,
                    name: CIStr::new("p0"),
                    ..Default::default()
                }]),
                ..Default::default()
            })),
            ..Default::default()
        });
        let mut db = DBInfo {
            id: 1,
            name: CIStr::new("test"),
            state: StatePublic,
            ..Default::default()
        };
        db.deprecated.tables = Some(vec![Arc::clone(&t1), Arc::clone(&tp)]);
        let mut builder = new_builder(None, None, new_data());
        builder
            .init_with_db_infos(vec![db], Vec::new(), Vec::new(), 1)
            .await
            .unwrap();
        let is: InfoSchemaRef = Arc::new(builder.build(u64::MAX).await);

        // 1. cal_remain_info_for_analyze_status unit cases.
        assert_eq!(
            cal_remain_info_for_analyze_status(0, 50, gotime::SECOND),
            (0, 100.0)
        );
        assert_eq!(
            cal_remain_info_for_analyze_status(100, 25, 10 * gotime::SECOND),
            (30 * gotime::SECOND, 0.25)
        );
        assert_eq!(
            cal_remain_info_for_analyze_status(100, 0, 0),
            (100 * gotime::SECOND, 0.01)
        );

        // Encode PD stats path for tid=100 record prefix.
        let encode_stats_path = |tid: i64| -> String {
            let prefix = tidb_tablecodec::tablecodec::gen_table_record_prefix(tid);
            let end_key = prefix.clone().prefix_next();
            let mut sk = Vec::new();
            tidb_codec::bytes::encode_bytes(&mut sk, &prefix);
            let mut ek = Vec::new();
            tidb_codec::bytes::encode_bytes(&mut ek, &end_key);
            let s = String::from_utf8_lossy(&tidb_base::gostd::url::query_escape(&sk)).into_owned();
            let e = String::from_utf8_lossy(&tidb_base::gostd::url::query_escape(&ek)).into_owned();
            format!("/pd/api/v1/stats/region?start_key={s}&end_key={e}")
        };
        let hex_encode =
            |bytes: &[u8]| -> String { bytes.iter().map(|b| format!("{b:02x}")).collect() };
        let encode_rule_hex = |tid: i64| -> (String, String) {
            let start = tidb_tablecodec::tablecodec::encode_table_prefix(tid);
            let end = start.clone().prefix_next();
            let mut sk = Vec::new();
            tidb_codec::bytes::encode_bytes(&mut sk, &start);
            let mut ek = Vec::new();
            tidb_codec::bytes::encode_bytes(&mut ek, &end);
            (hex_encode(&sk), hex_encode(&ek))
        };
        let (t1_sk, t1_ek) = encode_rule_hex(100);
        let (p0_sk, p0_ek) = encode_rule_hex(201);
        let (stale_sk, stale_ek) = encode_rule_hex(999);

        let mut http_responses = HashMap::new();
        http_responses.insert(
            encode_stats_path(100),
            Ok(DiagHttpResponse {
                status: 200,
                body: br#"{"count":4,"storage_keys":1000}"#.to_vec(),
            }),
        );
        let rules_json = format!(
            r#"[
              {{"id":"schema/test/t1","labels":[{{"key":"merge_option","value":"allow"}},{{"key":"key2","value":"v2"}},{{"key":"db","value":"test"}},{{"key":"table","value":"t1"}}],"rule_type":"key-range","data":[{{"start_key":"{t1_sk}","end_key":"{t1_ek}"}}]}},
              {{"id":"schema/test/tp/p0","labels":[{{"key":"merge_option","value":"deny"}},{{"key":"db","value":"test"}},{{"key":"table","value":"tp"}},{{"key":"partition","value":"p0"}}],"rule_type":"key-range","data":[{{"start_key":"{p0_sk}","end_key":"{p0_ek}"}}]}},
              {{"id":"invalidIDtest","labels":[{{"key":"merge_option","value":"allow"}}],"rule_type":"key-range","data":[{{"start_key":"{t1_sk}","end_key":"{t1_ek}"}}]}},
              {{"id":"schema/test/t1","labels":[{{"key":"merge_option","value":"allow"}}],"rule_type":"key-range","data":[{{"start_key":"aaaaa","end_key":"bbbbb"}}]}},
              {{"id":"schema/test/t1","labels":[{{"key":"merge_option","value":"allow"}}],"rule_type":"key-range","data":[{{"start_key":"{stale_sk}","end_key":"{stale_ek}"}}]}},
              {{"id":"schema/test/missing","labels":[{{"key":"merge_option","value":"allow"}}],"rule_type":"key-range","data":[{{"start_key":"{t1_sk}","end_key":"{t1_ek}"}}]}}
            ]"#
        );
        http_responses.insert(
            "/pd/api/v1/config/region-label/rules".to_owned(),
            Ok(DiagHttpResponse {
                status: 200,
                body: rules_json.into_bytes(),
            }),
        );

        let store = Arc::new(MockCsd3Store {
            http_responses: Mutex::new(http_responses),
            resource_groups: Mutex::new(Ok(vec![
                DiagResourceGroup {
                    name: "default".to_owned(),
                    mode: 1,
                    fill_rate: i32::MAX as u64,
                    burst_limit: -1,
                    priority: 8,
                    runaway_settings: None,
                    background_settings: None,
                },
                DiagResourceGroup {
                    name: "rg1".to_owned(),
                    mode: 1,
                    fill_rate: 500,
                    burst_limit: 0,
                    priority: 16,
                    runaway_settings: Some(DiagRunawaySettings {
                        rule: Some(DiagRunawayRule {
                            exec_elapsed_time_ms: 1000,
                            processed_keys: 1000,
                            request_unit: 500,
                        }),
                        action: 4, // SwitchGroup
                        watch: Some(DiagRunawayWatch {
                            tp: 2, // Similar
                            lasting_duration_ms: 10_000,
                        }),
                        switch_group_name: "rg_slow".to_owned(),
                    }),
                    background_settings: Some(DiagBackgroundSettings {
                        job_types: vec!["lightning".to_owned(), "br".to_owned()],
                        utilization_limit: 50,
                    }),
                },
                DiagResourceGroup {
                    name: "rg_kill".to_owned(),
                    mode: 1,
                    fill_rate: 200,
                    burst_limit: -1,
                    priority: 1,
                    runaway_settings: Some(DiagRunawaySettings {
                        rule: Some(DiagRunawayRule {
                            exec_elapsed_time_ms: 5000,
                            processed_keys: 0,
                            request_unit: 0,
                        }),
                        action: 3, // Kill
                        watch: Some(DiagRunawayWatch {
                            tp: 1, // Exact
                            lasting_duration_ms: 0,
                        }),
                        switch_group_name: String::new(),
                    }),
                    background_settings: None,
                },
                DiagResourceGroup {
                    name: "raw_rg".to_owned(),
                    mode: 2, // RawMode -> NULLs
                    fill_rate: 100,
                    burst_limit: 0,
                    priority: 8,
                    runaway_settings: None,
                    background_settings: None,
                },
            ])),
        });

        struct AllowOnlyT1Priv;
        impl PrivilegeManager for AllowOnlyT1Priv {
            fn request_verification(
                &self,
                _: &[RoleIdentity],
                db: &str,
                table: &str,
                _: &str,
                _: mysql::PrivilegeType,
            ) -> bool {
                db == "test" && table == "t1"
            }
            fn request_verification_with_user(
                &self,
                db: &str,
                table: &str,
                _: &str,
                _: mysql::PrivilegeType,
                _: Option<&UserIdentity>,
            ) -> bool {
                db == "test" && table == "t1"
            }
            fn request_dynamic_verification(&self, _: &[RoleIdentity], _: &str, _: bool) -> bool {
                false
            }
            fn request_dynamic_verification_with_user(
                &self,
                _: &str,
                _: bool,
                _: Option<&UserIdentity>,
            ) -> bool {
                false
            }
            fn db_is_visible(&self, _: &[RoleIdentity], db: &str) -> bool {
                db == "test"
            }
        }

        // 2. ANALYZE_STATUS: TZ conversion (+08:00), finished/merge-global/running-missing-table/running-pd-fallback, priv filter.
        let tz_plus8 = gotime::fixed_zone("UTC+8", 8 * 3600);
        let analyze_meta = Arc::clone(
            is.table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new(TableAnalyzeStatus),
            )
            .await
            .unwrap()
            .meta(),
        );
        let start_utc = gotime::unix(1_700_000_000, 0).in_loc(&gotime::utc());
        let end_utc = gotime::unix(1_700_000_060, 0).in_loc(&gotime::utc());
        let recent_start = gotime::now().add(-10 * gotime::SECOND);
        let jobs = vec![
            AnalyzeJobEntry {
                table_schema: "test".into(),
                table_name: "t1".into(),
                partition_name: String::new(),
                job_info: "analyze table all columns".into(),
                processed_rows: 100,
                start_time_utc: Some(start_utc.clone()),
                end_time_utc: Some(end_utc.clone()),
                state: "finished".into(),
                fail_reason: None,
                instance: "127.0.0.1:4000".into(),
                process_id: Some(77),
            },
            AnalyzeJobEntry {
                table_schema: "test".into(),
                table_name: "t1".into(),
                partition_name: String::new(),
                job_info: "merge global stats for test.t1".into(),
                processed_rows: 100,
                start_time_utc: Some(recent_start.clone()),
                end_time_utc: None,
                state: "running".into(),
                fail_reason: None,
                instance: "127.0.0.1:4000".into(),
                process_id: Some(78),
            },
            AnalyzeJobEntry {
                table_schema: "test".into(),
                table_name: "t1".into(),
                partition_name: String::new(),
                job_info: "analyze table all columns".into(),
                processed_rows: 250,
                start_time_utc: Some(recent_start.clone()),
                end_time_utc: None,
                state: "running".into(),
                fail_reason: None,
                instance: "127.0.0.1:4000".into(),
                process_id: Some(79),
            },
            AnalyzeJobEntry {
                table_schema: "test".into(),
                table_name: "deleted_tbl".into(),
                partition_name: String::new(),
                job_info: "analyze table all columns".into(),
                processed_rows: 50,
                start_time_utc: Some(recent_start.clone()),
                end_time_utc: None,
                state: "running".into(),
                fail_reason: None,
                instance: "127.0.0.1:4000".into(),
                process_id: None,
            },
        ];
        let mut r = MemTableRetriever::new(
            Arc::clone(&analyze_meta),
            analyze_meta.columns.clone().unwrap_or_default(),
            None,
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            Arc::clone(&tz_plus8),
            None,
            false,
            None,
        )
        .with_storage(Some(Arc::clone(&store) as Arc<dyn Storage>), None)
        .with_analyze_jobs(Some(jobs.clone()));
        let rows = r.retrieve().await.unwrap();
        assert_eq!(rows.len(), 4);
        // Finished row: UTC 2023-11-14 22:13:20 -> +08:00 2023-11-15 06:13:20.
        assert_eq!(rows[0][5].get_mysql_time().string(), b"2023-11-15 06:13:20");
        assert_eq!(rows[0][6].get_mysql_time().string(), b"2023-11-15 06:14:20");
        assert!(rows[0][8].is_null());
        assert_eq!(rows[0][10].get_uint64(), 77);
        assert!(rows[0][11].is_null() && rows[0][12].is_null() && rows[0][13].is_null());
        // merge global stats skips remaining duration calculation.
        assert!(rows[1][11].is_null() && rows[1][12].is_null() && rows[1][13].is_null());
        // Running job on t1 with PD count>2 fallback (storage_keys=1000, processed=250).
        // Without StatsHandle, tid stays 0 so storage fallback queries tid=0 (not mocked -> 0.0 -> 100.0%).
        assert!(!rows[2][11].is_null());
        assert_eq!(rows[2][12].get_float64(), 100.0);
        assert_eq!(rows[2][13].get_int64(), 0);
        // Running job on deleted_tbl: table_by_name error -> REMAINING_SECONDS NULL, PROGRESS 0.0, ESTIMATED 0.
        assert!(rows[3][11].is_null());
        assert_eq!(rows[3][12].get_float64(), 0.0);
        assert_eq!(rows[3][13].get_int64(), 0);

        // Privilege filter keeps only test.t1 (3 rows, drops deleted_tbl).
        let mut r_priv = MemTableRetriever::new(
            Arc::clone(&analyze_meta),
            analyze_meta.columns.clone().unwrap_or_default(),
            None,
            Arc::clone(&is),
            Some(Arc::new(AllowOnlyT1Priv)),
            Vec::new(),
            None,
            Arc::clone(&tz_plus8),
            None,
            false,
            None,
        )
        .with_storage(Some(Arc::clone(&store) as Arc<dyn Storage>), None)
        .with_analyze_jobs(Some(jobs));
        assert_eq!(r_priv.retrieve().await.unwrap().len(), 3);

        // Running job without start_time_utc returns "invalid start time".
        let mut r_err = MemTableRetriever::new(
            Arc::clone(&analyze_meta),
            analyze_meta.columns.clone().unwrap_or_default(),
            None,
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            Arc::clone(&tz_plus8),
            None,
            false,
            None,
        )
        .with_analyze_jobs(Some(vec![AnalyzeJobEntry {
            table_schema: "test".into(),
            table_name: "t1".into(),
            partition_name: String::new(),
            job_info: "analyze table".into(),
            processed_rows: 10,
            start_time_utc: None,
            end_time_utc: None,
            state: "running".into(),
            fail_reason: None,
            instance: "127.0.0.1:4000".into(),
            process_id: None,
        }]));
        let err = r_err.retrieve().await.unwrap_err();
        assert!(
            String::from_utf8_lossy(&err.error()).contains("invalid start time"),
            "{err}"
        );

        // 3. ATTRIBUTES: valid table + partition rules, invalid/bad-hex/stale/missing skipped, priv filter.
        let attrs_meta = Arc::clone(
            is.table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new(TableAttributes),
            )
            .await
            .unwrap()
            .meta(),
        );
        let mut ra = MemTableRetriever::new(
            Arc::clone(&attrs_meta),
            attrs_meta.columns.clone().unwrap_or_default(),
            None,
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            gotime::utc(),
            None,
            false,
            None,
        )
        .with_storage(Some(Arc::clone(&store) as Arc<dyn Storage>), None);
        let attr_rows = ra.retrieve().await.unwrap();
        assert_eq!(attr_rows.len(), 2);
        assert_eq!(attr_rows[0][0].get_string(), b"schema/test/t1");
        assert_eq!(attr_rows[0][1].get_string(), b"key-range");
        assert_eq!(
            attr_rows[0][2].get_string(),
            br#""merge_option=allow","key2=v2""#
        );
        assert_eq!(
            attr_rows[0][3].get_string(),
            format!("[{t1_sk}, {t1_ek}]").as_bytes()
        );
        assert_eq!(attr_rows[1][0].get_string(), b"schema/test/tp/p0");
        assert_eq!(attr_rows[1][2].get_string(), br#""merge_option=deny""#);

        // Privilege filter keeps only test.t1.
        let mut ra_priv = MemTableRetriever::new(
            Arc::clone(&attrs_meta),
            attrs_meta.columns.clone().unwrap_or_default(),
            None,
            Arc::clone(&is),
            Some(Arc::new(AllowOnlyT1Priv)),
            Vec::new(),
            None,
            gotime::utc(),
            None,
            false,
            None,
        )
        .with_storage(Some(Arc::clone(&store) as Arc<dyn Storage>), None);
        let attr_priv_rows = ra_priv.retrieve().await.unwrap();
        assert_eq!(attr_priv_rows.len(), 1);
        assert_eq!(attr_priv_rows[0][0].get_string(), b"schema/test/t1");

        // 4. RESOURCE_GROUPS: default, custom RU+runaway+background, kill+unlimited watch, RawMode NULLs, error cases.
        let rg_meta = Arc::clone(
            is.table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new(TableResourceGroups),
            )
            .await
            .unwrap()
            .meta(),
        );
        let mut rg_r = MemTableRetriever::new(
            Arc::clone(&rg_meta),
            rg_meta.columns.clone().unwrap_or_default(),
            None,
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            gotime::utc(),
            None,
            false,
            None,
        )
        .with_storage(Some(Arc::clone(&store) as Arc<dyn Storage>), None);
        let rg_rows = rg_r.retrieve().await.unwrap();
        assert_eq!(rg_rows.len(), 4);
        assert_eq!(rg_rows[0][0].get_string(), b"default");
        assert_eq!(rg_rows[0][1].get_string(), b"UNLIMITED");
        assert_eq!(rg_rows[0][2].get_string(), b"MEDIUM");
        assert_eq!(rg_rows[0][3].get_string(), b"YES");
        assert!(rg_rows[0][4].is_null() && rg_rows[0][5].is_null());

        assert_eq!(rg_rows[1][0].get_string(), b"rg1");
        assert_eq!(rg_rows[1][1].get_string(), b"500");
        assert_eq!(rg_rows[1][2].get_string(), b"HIGH");
        assert_eq!(rg_rows[1][3].get_string(), b"NO");
        assert_eq!(
            rg_rows[1][4].get_string(),
            b"EXEC_ELAPSED='1s', PROCESSED_KEYS=1000, RU=500, ACTION=SWITCH_GROUP(rg_slow), WATCH=SIMILAR DURATION='10s'"
        );
        assert_eq!(
            rg_rows[1][5].get_string(),
            b"TASK_TYPES='lightning,br', UTILIZATION_LIMIT=50"
        );

        assert_eq!(rg_rows[2][0].get_string(), b"rg_kill");
        assert_eq!(rg_rows[2][2].get_string(), b"LOW");
        assert_eq!(rg_rows[2][3].get_string(), b"YES");
        assert_eq!(
            rg_rows[2][4].get_string(),
            b"EXEC_ELAPSED='5s', ACTION=KILL, WATCH=EXACT DURATION=UNLIMITED"
        );
        assert!(rg_rows[2][5].is_null());

        assert_eq!(rg_rows[3][0].get_string(), b"raw_rg");
        assert!(rg_rows[3][1..].iter().all(|d| d.is_null()));

        // Runaway settings with missing rule returns error.
        *store.resource_groups.lock().unwrap() = Ok(vec![DiagResourceGroup {
            name: "bad_rg".to_owned(),
            mode: 1,
            fill_rate: 100,
            burst_limit: 0,
            priority: 8,
            runaway_settings: Some(DiagRunawaySettings {
                rule: None,
                action: 1,
                watch: None,
                switch_group_name: String::new(),
            }),
            background_settings: None,
        }]);
        let mut rg_bad = MemTableRetriever::new(
            Arc::clone(&rg_meta),
            rg_meta.columns.clone().unwrap_or_default(),
            None,
            Arc::clone(&is),
            None,
            Vec::new(),
            None,
            gotime::utc(),
            None,
            false,
            None,
        )
        .with_storage(Some(Arc::clone(&store) as Arc<dyn Storage>), None);
        let bad_err = rg_bad.retrieve().await.unwrap_err();
        assert!(
            String::from_utf8_lossy(&bad_err.error())
                .contains("unexpected runaway config in resource group"),
            "{bad_err}"
        );

        // PD RPC error is wrapped with exact Go prefix.
        *store.resource_groups.lock().unwrap() = Err("pd down".to_owned());
        let mut rg_pd_err = MemTableRetriever::new(
            Arc::clone(&rg_meta),
            rg_meta.columns.clone().unwrap_or_default(),
            None,
            is,
            None,
            Vec::new(),
            None,
            gotime::utc(),
            None,
            false,
            None,
        )
        .with_storage(Some(store), None);
        let pd_err = rg_pd_err.retrieve().await.unwrap_err();
        assert_eq!(
            String::from_utf8_lossy(&pd_err.error()),
            "failed to access resource group manager, error message is pd down"
        );
    }

    #[tokio::test]
    async fn csd3_approx_table_count_cache_ttl_and_partitioned_table_sum() {
        use std::collections::BTreeMap;
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tidb_kv::diag::{
            DiagHttpResponse, DiagLockWaitEntry, DiagLogStream, DiagPdMembers, DiagRegionInfo,
            DiagResourceGroup, DiagSearchLogRequest, DiagServerInfoItem, DiagStorage,
            DiagStoreMeta,
        };
        use tidb_kv::key::{Handle, IntHandle, Key};
        use tidb_kv::kv::{
            BatchGetOption, BatchGetter, Client, GetOption, Getter, Iterator as KvIterator,
            KvFuture, OptionValue, Retriever, Snapshot, Storage, Transaction, TxnOption,
            ValueEntry, new_value_entry,
        };
        use tidb_kv::version::Version;

        struct MemIter {
            pairs: Vec<(Vec<u8>, Vec<u8>)>,
            idx: usize,
            cur_key: Key,
        }
        impl KvIterator for MemIter {
            fn valid(&self) -> bool {
                self.idx < self.pairs.len()
            }
            fn key(&self) -> &Key {
                &self.cur_key
            }
            fn value(&self) -> &[u8] {
                self.pairs.get(self.idx).map_or(&[], |p| p.1.as_slice())
            }
            fn next(&mut self) -> KvFuture<'_, ()> {
                self.idx += 1;
                self.cur_key = Key(self
                    .pairs
                    .get(self.idx)
                    .map(|p| p.0.clone())
                    .unwrap_or_default());
                Box::pin(async { Ok(()) })
            }
            fn close(&mut self) {}
        }

        struct CountingSnap {
            data: BTreeMap<Vec<u8>, Vec<u8>>,
            kv_iter_calls: Arc<AtomicUsize>,
        }
        impl Getter for CountingSnap {
            fn get<'a>(
                &'a self,
                _: &'a tidb_kv::Context,
                k: &'a Key,
                _: &'a [GetOption],
            ) -> KvFuture<'a, ValueEntry> {
                let res = match self.data.get(&k.0) {
                    Some(v) => Ok(new_value_entry(v.clone(), 0)),
                    None => Err(tidb_kv::error::ErrNotExist.clone()),
                };
                Box::pin(async move { res })
            }
        }
        impl BatchGetter for CountingSnap {
            fn batch_get<'a>(
                &'a self,
                _: &'a tidb_kv::Context,
                _: &'a [Key],
                _: &'a [BatchGetOption],
            ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
                unimplemented!()
            }
        }
        impl Retriever for CountingSnap {
            fn iter<'a: 'f, 'f>(
                &'a self,
                k: &'f Key,
                upper: &'f Key,
            ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
                self.kv_iter_calls.fetch_add(1, Ordering::SeqCst);
                let pairs: Vec<_> = self
                    .data
                    .range(k.0.clone()..)
                    .take_while(|(key, _)| {
                        upper.0.is_empty() || key.as_slice() < upper.0.as_slice()
                    })
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                let cur_key = Key(pairs.first().map(|p| p.0.clone()).unwrap_or_default());
                Box::pin(async move {
                    Ok(Box::new(MemIter {
                        pairs,
                        idx: 0,
                        cur_key,
                    }) as Box<dyn KvIterator + 'a>)
                })
            }
            fn iter_reverse<'a: 'f, 'f>(
                &'a self,
                _: &'f Key,
                _: &'f Key,
            ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
                unimplemented!()
            }
        }
        impl Snapshot for CountingSnap {
            fn set_option(&self, _: isize, _: OptionValue) {}
        }

        struct CountingStore {
            data: Mutex<BTreeMap<Vec<u8>, Vec<u8>>>,
            pd_resp: Mutex<Result<DiagHttpResponse, String>>,
            pd_calls: AtomicUsize,
            kv_iter_calls: Arc<AtomicUsize>,
        }
        impl DiagStorage for CountingStore {
            fn get_all_stores(&self, _: bool) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_cached_tikv_stores(&self) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_store(&self, _: u64) -> KvFuture<'_, DiagStoreMeta> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn get_region_by_id(&self, _: u64) -> KvFuture<'_, Option<DiagRegionInfo>> {
                Box::pin(async { Ok(None) })
            }
            fn get_members(&self) -> KvFuture<'_, DiagPdMembers> {
                Box::pin(async { Ok(DiagPdMembers::default()) })
            }
            fn pd_http_urls(&self) -> KvFuture<'_, Vec<String>> {
                Box::pin(async { Ok(vec!["http://127.0.0.1:2379".to_owned()]) })
            }
            fn pd_http_get<'a>(
                &'a self,
                _: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: std::time::Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                self.pd_calls.fetch_add(1, Ordering::SeqCst);
                let res = self.pd_resp.lock().unwrap().clone();
                Box::pin(async move { res.map_err(tidb_base::errors::new) })
            }
            fn http_get_node<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: std::time::Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn list_resource_groups(&self) -> KvFuture<'_, Vec<DiagResourceGroup>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_lock_wait_info<'a>(
                &'a self,
                _: &'a str,
                _: std::time::Duration,
            ) -> KvFuture<'a, Vec<DiagLockWaitEntry>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_ti_flash_system_table<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: std::time::Duration,
            ) -> KvFuture<'a, Vec<u8>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn fetch_server_info<'a>(
                &'a self,
                _: &'a str,
                _: i32,
                _: std::time::Duration,
            ) -> KvFuture<'a, Vec<DiagServerInfoItem>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn search_log<'a>(
                &'a self,
                _: &'a str,
                _: DiagSearchLogRequest,
            ) -> KvFuture<'a, DiagLogStream> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
        }
        impl Storage for CountingStore {
            fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
                Arc::new(CountingSnap {
                    data: self.data.lock().unwrap().clone(),
                    kv_iter_calls: Arc::clone(&self.kv_iter_calls),
                })
            }
            fn get_client(&self) -> Arc<dyn Client> {
                unimplemented!()
            }
            fn close(&self) -> Result<(), Error> {
                Ok(())
            }
            fn uuid(&self) -> String {
                "counting-csd3".to_owned()
            }
            fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
                Box::pin(async { Ok(Version { ver: 100 }) })
            }
            fn name(&self) -> String {
                "counting-csd3".to_owned()
            }
            fn describe(&self) -> String {
                "counting-csd3".to_owned()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
            fn diag_storage(&self) -> Option<&dyn DiagStorage> {
                Some(self)
            }
        }

        let insert_rows = |store: &CountingStore, tid: i64, ids: std::ops::RangeInclusive<i64>| {
            let mut map = store.data.lock().unwrap();
            for id in ids {
                let k = tidb_tablecodec::tablecodec::encode_row_key(
                    tid,
                    &Handle::Int(IntHandle(id)).encoded(),
                );
                map.insert(k.0, vec![1]);
            }
        };

        let store = Arc::new(CountingStore {
            data: Mutex::new(BTreeMap::new()),
            pd_resp: Mutex::new(Ok(DiagHttpResponse {
                status: 200,
                body: br#"{"count":1,"storage_keys":7}"#.to_vec(),
            })),
            pd_calls: AtomicUsize::new(0),
            kv_iter_calls: Arc::new(AtomicUsize::new(0)),
        });
        insert_rows(&store, 109, 1..=7);
        let storage_arc: Arc<dyn Storage> = Arc::clone(&store) as Arc<dyn Storage>;

        let cache = ApproximateTableCountCache::new(APPROX_TABLE_COUNT_TTL, 16);
        let t0 = std::time::Instant::now();

        // 1. First query hits PD + KV and returns 7.
        let c1 = get_approximate_table_count_with_cache(
            &cache,
            t0,
            Some(&storage_arc),
            109,
            "c3",
            "t9",
            "",
            &[109],
        )
        .await;
        assert_eq!(c1, 7.0);
        assert_eq!(store.pd_calls.load(Ordering::SeqCst), 1);
        assert_eq!(store.kv_iter_calls.load(Ordering::SeqCst), 1);

        // 2. Insert 3 rows and query again within 30s TTL -> cached 7, zero PD or KV hits.
        insert_rows(&store, 109, 8..=10);
        let c2 = get_approximate_table_count_with_cache(
            &cache,
            t0 + std::time::Duration::from_secs(29),
            Some(&storage_arc),
            109,
            "c3",
            "t9",
            "",
            &[109],
        )
        .await;
        assert_eq!(c2, 7.0);
        assert_eq!(store.pd_calls.load(Ordering::SeqCst), 1);
        assert_eq!(store.kv_iter_calls.load(Ordering::SeqCst), 1);

        // 3. After 30s TTL expires -> recomputes and returns 10.
        let c3 = get_approximate_table_count_with_cache(
            &cache,
            t0 + std::time::Duration::from_secs(30),
            Some(&storage_arc),
            109,
            "c3",
            "t9",
            "",
            &[109],
        )
        .await;
        assert_eq!(c3, 10.0);
        assert_eq!(store.pd_calls.load(Ordering::SeqCst), 2);
        assert_eq!(store.kv_iter_calls.load(Ordering::SeqCst), 2);

        // 4. Failure result (0.0) is cached within TTL without re-hitting PD (Go pd.go:82-84).
        *store.pd_resp.lock().unwrap() = Err("pd unreachable".to_owned());
        let f1 = get_approximate_table_count_with_cache(
            &cache,
            t0,
            Some(&storage_arc),
            110,
            "c3",
            "t_err",
            "",
            &[110],
        )
        .await;
        assert_eq!(f1, 0.0);
        assert_eq!(store.pd_calls.load(Ordering::SeqCst), 3);
        let f2 = get_approximate_table_count_with_cache(
            &cache,
            t0 + std::time::Duration::from_secs(10),
            Some(&storage_arc),
            110,
            "c3",
            "t_err",
            "",
            &[110],
        )
        .await;
        assert_eq!(f2, 0.0);
        assert_eq!(store.pd_calls.load(Ordering::SeqCst), 3);

        // 5. Partitioned table with empty partition_name sums record keys across all partition IDs
        // (matching Go `SELECT COUNT(*) FROM db.tbl`, pd.go:113-117).
        *store.pd_resp.lock().unwrap() = Ok(DiagHttpResponse {
            status: 200,
            body: br#"{"count":1,"storage_keys":0}"#.to_vec(),
        });
        insert_rows(&store, 501, 1..=2);
        insert_rows(&store, 502, 1..=1);
        let part_cnt = get_approximate_table_count_with_cache(
            &cache,
            t0,
            Some(&storage_arc),
            500,
            "c3",
            "tp",
            "",
            &[501, 502],
        )
        .await;
        assert_eq!(part_cnt, 3.0);
    }

    #[tokio::test]
    async fn r99_data_lock_waits_batch_over_1024_no_panic_and_aligned_digests() {
        use tidb_kv::diag::DiagLockWaitEntry;
        use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
        use tidb_kv::version::Version;

        struct FakeBackoffer;
        impl tidb_store::copr::tikv::Backoffer for FakeBackoffer {
            async fn backoff_region_miss(&mut self, _err: Error) -> Result<(), Error> {
                Ok(())
            }
            async fn backoff_with_max_sleep_txn_lock_fast(
                &mut self,
                _max_sleep_ms: i64,
                _err: Error,
            ) -> Result<(), Error> {
                Ok(())
            }
            fn get_total_sleep(&self) -> i64 {
                0
            }
            fn get_backoff_times(&self) -> HashMap<String, isize> {
                HashMap::new()
            }
            fn get_backoff_sleep_ms(&self) -> HashMap<String, isize> {
                HashMap::new()
            }
        }
        struct FakeCopHelper {
            remote_digests: HashMap<String, String>,
            seen_requests: Arc<std::sync::Mutex<Vec<tipb::DagRequest>>>,
        }
        impl tidb_store::copr::tikv::ClientHelper for FakeCopHelper {
            type Backoffer = FakeBackoffer;
            async fn send_req_ctx(
                &self,
                _bo: &mut Self::Backoffer,
                _req: tikv_client::proto::coprocessor::Request,
                _region: tidb_store::copr::tikv::RegionVerID,
                _timeout: std::time::Duration,
                _replica_read: tikv_client::ReplicaRead,
                _stale_read: tikv_client::CopStaleRead,
                _stats: Option<&tidb_store::copr::tikv::ReqStats>,
            ) -> Result<
                (
                    tikv_client::proto::coprocessor::Response,
                    Option<tidb_store::copr::tikv::RPCContext>,
                    String,
                ),
                Error,
            > {
                unreachable!("DATA_LOCK_WAITS digest lookup must use EndpointType::TiDB")
            }
            async fn send_tidb_cop_req(
                &self,
                _bo: &mut Self::Backoffer,
                req: tikv_client::proto::coprocessor::Request,
                store_addr: &str,
                _timeout: std::time::Duration,
                _stats: Option<&tidb_store::copr::tikv::ReqStats>,
            ) -> Result<
                (
                    tikv_client::proto::coprocessor::Response,
                    Option<tidb_store::copr::tikv::RPCContext>,
                    String,
                ),
                Error,
            > {
                use protobuf::Message as _;
                assert_eq!(req.tp, tidb_kv::kv::ReqTypeDAG);
                let dag: tipb::DagRequest = protobuf::parse_from_bytes(&req.data).unwrap();
                self.seen_requests.lock().unwrap().push(dag);
                let mut rows_data = Vec::new();
                for (digest, text) in &self.remote_digests {
                    let tz = tidb_base::gostd::time::utc();
                    tidb_codec::codec::encode_value(
                        &tz,
                        &mut rows_data,
                        &[str_datum(digest), str_datum(text)],
                    )
                    .unwrap();
                }
                let mut sel_resp = tipb::SelectResponse::default();
                sel_resp.set_encode_type(tipb::EncodeType::TypeDefault);
                if !rows_data.is_empty() {
                    let mut ch = tipb::Chunk::default();
                    ch.set_rows_data(rows_data);
                    sel_resp.set_chunks(vec![ch].into());
                }
                let resp = tikv_client::proto::coprocessor::Response {
                    data: sel_resp.write_to_bytes().unwrap(),
                    ..Default::default()
                };
                let ctx = tidb_store::copr::tikv::RPCContext {
                    addr: store_addr.to_owned(),
                    ..Default::default()
                };
                Ok((resp, Some(ctx), store_addr.to_owned()))
            }
            async fn resolve_lock_and_wait(
                &self,
                _bo: &mut Self::Backoffer,
                _lock_info: tikv_client::proto::kvrpcpb::LockInfo,
            ) -> Result<(), Error> {
                Ok(())
            }
        }
        struct FakeTiDBCopStore {
            remote_digests: HashMap<String, String>,
            seen_requests: Arc<std::sync::Mutex<Vec<tipb::DagRequest>>>,
            safe_point: u64,
        }
        impl tidb_store::copr::tikv::TiKVRegionCache for FakeTiDBCopStore {
            type Backoffer = FakeBackoffer;
            async fn batch_locate_key_ranges(
                &self,
                _bo: &mut Self::Backoffer,
                _key_ranges: &[tidb_kv::key::KeyRange],
                _need_leader: bool,
                _need_buckets: bool,
            ) -> Result<Vec<tidb_store::copr::tikv::KeyLocation>, Error> {
                unreachable!("kv.TiDB memtable tasks do not locate TiKV regions")
            }
            async fn get_tikv_rpc_context(
                &self,
                _bo: &mut Self::Backoffer,
                _id: tidb_store::copr::tikv::RegionVerID,
                _replica_read: tidb_kv::option::ReplicaReadType,
                _follower_store_seed: u32,
            ) -> Result<Option<tidb_store::copr::tikv::RPCContext>, Error> {
                Ok(None)
            }
            async fn update_buckets_if_needed(
                &self,
                _region: tidb_store::copr::tikv::RegionVerID,
                _latest_buckets_ver: u64,
            ) {
            }
        }
        impl tidb_store::copr::tikv::TiKVStore for FakeTiDBCopStore {
            type Helper = FakeCopHelper;
            fn new_client_helper(&self, _start_ts: u64, _resolved_start_ts: bool) -> Self::Helper {
                FakeCopHelper {
                    remote_digests: self.remote_digests.clone(),
                    seen_requests: Arc::clone(&self.seen_requests),
                }
            }
            fn new_backoffer(
                &self,
                _max_sleep_ms: i64,
                _vars: &tidb_kv::copr::Variables,
            ) -> Self::Backoffer {
                FakeBackoffer
            }
            fn check_visibility(&self, start_ts: u64) -> Result<(), Error> {
                if start_ts < self.safe_point {
                    return Err(tidb_base::errors::new(format!(
                        "GC life time is shorter than transaction duration: start_ts={start_ts} < safe_point={}",
                        self.safe_point
                    )));
                }
                Ok(())
            }
        }
        struct FakeServerInfoProvider;
        impl tidb_kv::ServerInfoProvider for FakeServerInfoProvider {
            fn get_all_server_info(&self) -> KvFuture<'_, Vec<tidb_kv::TiDBServerEndpoint>> {
                Box::pin(async {
                    Ok(vec![tidb_kv::TiDBServerEndpoint {
                        ddl_id: "peer-go-1".to_owned(),
                        ip: "127.0.0.1".to_owned(),
                        status_port: 10080,
                        server_id: 1,
                    }])
                })
            }
        }
        struct MockLockWaitStore {
            waits: Vec<DiagLockWaitEntry>,
            client: Option<Arc<dyn Client>>,
        }
        impl Storage for MockLockWaitStore {
            fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
                unimplemented!("unused")
            }
            fn get_client(&self) -> Arc<dyn Client> {
                self.client
                    .as_ref()
                    .map(Arc::clone)
                    .expect("mock client configured when SQL_DIGEST_TEXT remote lookup runs")
            }
            fn close(&self) -> Result<(), Error> {
                Ok(())
            }
            fn uuid(&self) -> String {
                "mock-csd5-lw".to_owned()
            }
            fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
                Box::pin(async { Ok(Version { ver: 1 }) })
            }
            fn name(&self) -> String {
                "mock-csd5-lw".to_owned()
            }
            fn describe(&self) -> String {
                "mock-csd5-lw".to_owned()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
            fn get_lock_waits<'a>(&'a self) -> KvFuture<'a, Vec<DiagLockWaitEntry>> {
                let waits = self.waits.clone();
                Box::pin(async move { Ok(waits) })
            }
        }

        let mut builder = new_builder(None, None, new_data());
        builder
            .init_with_db_infos(Vec::new(), Vec::new(), Vec::new(), 1)
            .await
            .unwrap();
        let is = Arc::new(builder.build(u64::MAX).await);
        let tbl = is
            .table_by_name_resident(
                &CIStr::new("INFORMATION_SCHEMA"),
                &CIStr::new(tidb_infoschema::memtables::TableDataLockWaits),
            )
            .unwrap()
            .expect("DATA_LOCK_WAITS registered");
        let meta = Arc::clone(tbl.meta());
        let cols = meta.columns.as_deref().unwrap_or(&[]).to_vec();

        // Build 1025 lock-wait entries with distinct ResourceGroupTag SQL digests + 2 resolving locks.
        // Go TiDB v8.5.8 panics at index 1024 on batch 0 (`infoschema_reader.go:3167-3175`, #1254).
        let mut waits = Vec::with_capacity(1025);
        for i in 0u32..1025 {
            let digest_bytes = i.to_be_bytes().to_vec();
            let tag = tidb_store::util::resourcegrouptag::encode_resource_group_tag(
                Some(&digest_bytes),
                None,
                tidb_store::util::resourcegrouptag::get_resource_group_label_by_key(b"k"),
            );
            waits.push(DiagLockWaitEntry {
                txn: u64::from(i) + 1,
                wait_for_txn: u64::from(i) + 10_000,
                key_hash: u64::from(i),
                key: vec![0xab, 0xcd],
                resource_group_tag: tag.unwrap(),
                wait_time: 0,
            });
        }
        let store: Arc<dyn Storage> = Arc::new(MockLockWaitStore {
            waits,
            client: None,
        });

        // 1. Missing PROCESS privilege -> 1227.
        let mut denied = DataLockWaitsTableRetriever::new(
            Arc::clone(&meta),
            cols.clone(),
            Arc::clone(&is),
            None,
            Some(Arc::clone(&store)),
            false,
            None,
            tidb_kv::copr::Variables::default(),
        );
        let err = denied.retrieve().await.unwrap_err();
        assert!(err.to_string().contains("PROCESS"), "got: {err}");

        // 2. Full 1025 lock waits + 2 resolving locks across 2 batches (1024 + 3), 0 panic, aligned digests
        //    when SQL_DIGEST_TEXT is not requested.
        let resolving = vec![
            DiagResolvingLock {
                txn_id: 9001,
                lock_txn_id: 9002,
                key: vec![0x01, 0x02],
                primary: vec![0x01, 0x02],
            },
            DiagResolvingLock {
                txn_id: 9003,
                lock_txn_id: 9004,
                key: vec![0x03, 0x04],
                primary: vec![0x03, 0x04],
            },
        ];
        let cols_no_text = cols[..5].to_vec();
        let mut ret = DataLockWaitsTableRetriever::new(
            Arc::clone(&meta),
            cols_no_text,
            Arc::clone(&is),
            Some(Arc::clone(&is)),
            Some(Arc::clone(&store)),
            true,
            None,
            tidb_kv::copr::Variables::default(),
        )
        .with_resolving_locks(resolving);

        let batch1 = ret.retrieve().await.unwrap();
        assert_eq!(batch1.len(), 1024);
        assert_eq!(batch1[0][0].get_string(), b"ABCD");
        assert_eq!(batch1[0][2].get_uint64(), 1);
        assert_eq!(batch1[0][3].get_uint64(), 10_000);
        assert_eq!(batch1[0][4].get_string(), b"00000000");
        assert_eq!(batch1[1023][2].get_uint64(), 1024);
        assert_eq!(batch1[1023][4].get_string(), b"000003ff");

        let batch2 = ret.retrieve().await.unwrap();
        assert_eq!(batch2.len(), 3);
        // Row 0 of batch 2 is lockWait[1024] -> digest 0x00000400 (NOT 0x00000000!).
        assert_eq!(batch2[0][2].get_uint64(), 1025);
        assert_eq!(batch2[0][3].get_uint64(), 11_024);
        assert_eq!(batch2[0][4].get_string(), b"00000400");
        // Rows 1 & 2 of batch 2 are the 2 resolving locks with NULL digests.
        assert_eq!(batch2[1][0].get_string(), b"0102");
        assert_eq!(batch2[1][2].get_uint64(), 9001);
        assert_eq!(batch2[1][3].get_uint64(), 9002);
        assert!(batch2[1][4].is_null());
        assert_eq!(batch2[2][0].get_string(), b"0304");
        assert_eq!(batch2[2][2].get_uint64(), 9003);

        // Batch 3 -> EOF.
        assert!(ret.retrieve().await.unwrap().is_empty());

        // 3. Column pruning (only KEY & TRX_ID requested).
        let pruned_cols = vec![Arc::clone(&cols[0]), Arc::clone(&cols[2])];
        let mut pruned = DataLockWaitsTableRetriever::new(
            Arc::clone(&meta),
            pruned_cols,
            Arc::clone(&is),
            None,
            Some(Arc::clone(&store)),
            true,
            None,
            tidb_kv::copr::Variables::default(),
        );
        let p_batch1 = pruned.retrieve().await.unwrap();
        assert_eq!(p_batch1.len(), 1024);
        assert_eq!(p_batch1[0].len(), 2);
        assert_eq!(p_batch1[0][0].get_string(), b"ABCD");
        assert_eq!(p_batch1[0][1].get_uint64(), 1);

        // 3b. Live DiagStorage::resolving_locks wiring (no test override): DATA_LOCK_WAITS pulls
        //     in-flight snapshot lock-resolution entries directly from store.diag_storage() (#1264).
        use tidb_kv::diag::{
            DiagHttpResponse, DiagLogStream, DiagPdMembers, DiagRegionInfo, DiagResourceGroup,
            DiagSearchLogRequest, DiagServerInfoItem, DiagStorage, DiagStoreMeta,
        };
        struct LiveResolvingDiagStore(Vec<DiagResolvingLock>);
        impl Storage for LiveResolvingDiagStore {
            fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
                unimplemented!("unused")
            }
            fn get_client(&self) -> Arc<dyn Client> {
                unimplemented!("unused")
            }
            fn close(&self) -> Result<(), Error> {
                Ok(())
            }
            fn uuid(&self) -> String {
                "mock-live-resolving".to_owned()
            }
            fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
                Box::pin(async { Ok(Version { ver: 1 }) })
            }
            fn name(&self) -> String {
                "mock-live-resolving".to_owned()
            }
            fn describe(&self) -> String {
                "mock-live-resolving".to_owned()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
            fn get_lock_waits<'a>(&'a self) -> KvFuture<'a, Vec<DiagLockWaitEntry>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn diag_storage(&self) -> Option<&dyn DiagStorage> {
                Some(self)
            }
        }
        impl DiagStorage for LiveResolvingDiagStore {
            fn get_all_stores(&self, _: bool) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_cached_tikv_stores(&self) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_store(&self, _: u64) -> KvFuture<'_, DiagStoreMeta> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn get_region_by_id(&self, _: u64) -> KvFuture<'_, Option<DiagRegionInfo>> {
                Box::pin(async { Ok(None) })
            }
            fn get_members(&self) -> KvFuture<'_, DiagPdMembers> {
                Box::pin(async { Ok(DiagPdMembers::default()) })
            }
            fn pd_http_urls(&self) -> KvFuture<'_, Vec<String>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn pd_http_get<'a>(
                &'a self,
                _: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: std::time::Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn http_get_node<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: std::time::Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn list_resource_groups(&self) -> KvFuture<'_, Vec<DiagResourceGroup>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_lock_wait_info<'a>(
                &'a self,
                _: &'a str,
                _: std::time::Duration,
            ) -> KvFuture<'a, Vec<DiagLockWaitEntry>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_ti_flash_system_table<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: std::time::Duration,
            ) -> KvFuture<'a, Vec<u8>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn fetch_server_info<'a>(
                &'a self,
                _: &'a str,
                _: i32,
                _: std::time::Duration,
            ) -> KvFuture<'a, Vec<DiagServerInfoItem>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn search_log<'a>(
                &'a self,
                _: &'a str,
                _: DiagSearchLogRequest,
            ) -> KvFuture<'a, DiagLogStream> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn resolving_locks(&self) -> Vec<DiagResolvingLock> {
                self.0.clone()
            }
        }
        let live_store: Arc<dyn Storage> =
            Arc::new(LiveResolvingDiagStore(vec![DiagResolvingLock {
                txn_id: 4242,
                lock_txn_id: 4343,
                key: vec![0xca, 0xfe],
                primary: vec![0xca, 0xfe],
            }]));
        let mut live_ret = DataLockWaitsTableRetriever::new(
            Arc::clone(&meta),
            cols[..5].to_vec(),
            Arc::clone(&is),
            None,
            Some(live_store),
            true,
            None,
            tidb_kv::copr::Variables::default(),
        );
        let live_rows = live_ret.retrieve().await.unwrap();
        assert_eq!(live_rows.len(), 1);
        assert_eq!(live_rows[0][0].get_string(), b"CAFE");
        assert_eq!(live_rows[0][2].get_uint64(), 4242);
        assert_eq!(live_rows[0][3].get_uint64(), 4343);
        assert!(live_rows[0][4].is_null());

        // 4. SQL_DIGEST_TEXT: local hit succeeds; unknown non-empty digest returns 1235 (CSD8c).
        let local_digest_bytes = [0xde, 0xad, 0xbe, 0xef, 0xca, 0xfe, 0xba, 0xbe];
        let local_digest_hex = "deadbeefcafebabe";
        {
            struct DummyLazy;
            impl tidb_observe::stmtsummary::StmtExecLazyInfo for DummyLazy {
                fn get_original_sql(&self) -> Result<String, Error> {
                    Ok("select * from csd5_local_hit".to_owned())
                }
                fn get_encoded_plan(&self) -> (String, String, Option<String>) {
                    (String::new(), String::new(), None)
                }
                fn get_binary_plan(&self) -> Result<String, Error> {
                    Ok(String::new())
                }
                fn get_plan_digest(&self) -> String {
                    String::new()
                }
            }
            let sc = tidb_sessionctx::stmtctx::new_stmt_ctx();
            let lazy = DummyLazy;
            let sei = tidb_observe::stmtsummary::StmtExecInfo {
                schema_name: "test".to_owned(),
                charset: "utf8mb4".to_owned(),
                collation: "utf8mb4_bin".to_owned(),
                normalized_sql: "select * from `csd5_local_hit`".to_owned(),
                digest: local_digest_hex.to_owned(),
                prev_sql: String::new(),
                prev_sql_digest: String::new(),
                plan_digest: "p_csd5".to_owned(),
                user: "root".to_owned(),
                total_latency: 1,
                parse_latency: 1,
                compile_latency: 1,
                stmt_ctx: &sc,
                cop_tasks: None,
                exec_detail: Default::default(),
                mem_max: 0,
                disk_max: 0,
                start_time: tidb_base::gostd::time::now(),
                is_internal: false,
                succeed: true,
                plan_in_cache: false,
                plan_in_binding: false,
                exec_retry_count: 0,
                exec_retry_time: 0,
                stmt_exec_details: Default::default(),
                result_rows: 1,
                tikv_exec_details: Default::default(),
                cpu_usages: Default::default(),
                prepared: false,
                resource_group_name: "default".to_owned(),
                ru_details: None,
                plan_cache_unqualified: String::new(),
                lazy_info: &lazy,
            };
            tidb_observe::stmtsummary::StmtSummaryByDigestMap.add_statement(&sei);
        }
        let local_tag = tidb_store::util::resourcegrouptag::encode_resource_group_tag(
            Some(&local_digest_bytes),
            None,
            tidb_store::util::resourcegrouptag::get_resource_group_label_by_key(b"k"),
        )
        .unwrap();
        let remote_tag = tidb_store::util::resourcegrouptag::encode_resource_group_tag(
            Some(&[0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88]),
            None,
            tidb_store::util::resourcegrouptag::get_resource_group_label_by_key(b"k"),
        )
        .unwrap();
        let missing_tag = tidb_store::util::resourcegrouptag::encode_resource_group_tag(
            Some(&[0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00]),
            None,
            tidb_store::util::resourcegrouptag::get_resource_group_label_by_key(b"k"),
        )
        .unwrap();
        let local_store: Arc<dyn Storage> = Arc::new(MockLockWaitStore {
            waits: vec![DiagLockWaitEntry {
                txn: 1,
                wait_for_txn: 2,
                key_hash: 1,
                key: vec![0xab],
                resource_group_tag: local_tag.clone(),
                wait_time: 0,
            }],
            client: None,
        });
        let mut local_ret = DataLockWaitsTableRetriever::new(
            Arc::clone(&meta),
            cols.clone(),
            Arc::clone(&is),
            None,
            Some(local_store),
            true,
            None,
            tidb_kv::copr::Variables::default(),
        );
        let local_rows = local_ret.retrieve().await.unwrap();
        assert_eq!(local_rows.len(), 1);
        assert_eq!(local_rows[0][4].get_string(), local_digest_hex.as_bytes());
        assert_eq!(
            local_rows[0][5].get_string(),
            b"select * from `csd5_local_hit`"
        );

        let seen_requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut remote_digests = HashMap::new();
        remote_digests.insert(
            "1122334455667788".to_owned(),
            "update `t` set `v` = ? where `id` = ?".to_owned(),
        );
        let cop_store = Arc::new(
            tidb_store::copr::store::new_store_with_cache(
                Arc::new(FakeTiDBCopStore {
                    remote_digests,
                    seen_requests: Arc::clone(&seen_requests),
                    safe_point: 1_000_000,
                }),
                None,
                None,
                0,
            )
            .with_server_info_provider(Arc::new(FakeServerInfoProvider)),
        );
        let mock_client: Arc<dyn Client> = Arc::new(cop_store.get_client());
        let mixed_store: Arc<dyn Storage> = Arc::new(MockLockWaitStore {
            waits: vec![
                DiagLockWaitEntry {
                    txn: 1,
                    wait_for_txn: 2,
                    key_hash: 1,
                    key: vec![0xab],
                    resource_group_tag: local_tag,
                    wait_time: 0,
                },
                DiagLockWaitEntry {
                    txn: 3,
                    wait_for_txn: 4,
                    key_hash: 2,
                    key: vec![0xcd],
                    resource_group_tag: remote_tag,
                    wait_time: 0,
                },
                DiagLockWaitEntry {
                    txn: 5,
                    wait_for_txn: 6,
                    key_hash: 3,
                    key: vec![0xef],
                    resource_group_tag: missing_tag,
                    wait_time: 0,
                },
            ],
            client: Some(mock_client),
        });
        let user = UserIdentity {
            username: "root".to_owned(),
            hostname: "%".to_owned(),
            ..UserIdentity::default()
        };
        let mut mixed_ret = DataLockWaitsTableRetriever::new(
            meta,
            cols,
            is,
            None,
            Some(mixed_store),
            true,
            Some(user),
            tidb_kv::copr::Variables::default(),
        );
        let mixed_rows = mixed_ret.retrieve().await.unwrap();
        assert_eq!(mixed_rows.len(), 3);
        assert_eq!(
            mixed_rows[0][5].get_string(),
            b"select * from `csd5_local_hit`"
        );
        assert_eq!(mixed_rows[1][4].get_string(), b"1122334455667788");
        assert_eq!(
            mixed_rows[1][5].get_string(),
            b"update `t` set `v` = ? where `id` = ?"
        );
        assert_eq!(mixed_rows[2][4].get_string(), b"99aabbccddeeff00");
        assert!(mixed_rows[2][5].is_null());
        // Queried both CLUSTER_STATEMENTS_SUMMARY and CLUSTER_STATEMENTS_SUMMARY_HISTORY
        // (since `99aabbccddeeff00` remained unresolved after the first table), forwarding
        // `dagReq.User` and a Selection predicate on `DIGEST`.
        {
            let reqs = seen_requests.lock().unwrap();
            assert_eq!(reqs.len(), 2);
            assert_eq!(reqs[0].get_user().get_user_name(), "root");
            assert_eq!(reqs[0].get_executors().len(), 2);
            assert_eq!(
                reqs[0].get_executors()[1].get_tp(),
                tipb::ExecType::TypeSelection
            );
        }

        // 5. Async resolve_tcp_addr / resolve_loopback_addr: prefers first IPv4 for dual-stack
        //    hostnames (matching Go net.ResolveTCPAddr) and handles cross-family replacement.
        let resolved_lo = resolve_tcp_addr("localhost:3930").await.unwrap();
        assert!(
            resolved_lo.is_ipv4(),
            "expected IPv4 preference for localhost, got {resolved_lo}"
        );
        assert_eq!(resolved_lo.port(), 3930);

        let mut host_addr = "localhost:3930".to_owned();
        let mut real_status = "10.0.0.5:20170".to_owned();
        resolve_loopback_addr(&mut host_addr, &mut real_status).await;
        assert_eq!(host_addr, "10.0.0.5:3930");

        let mut lo_v4 = "127.0.0.1:3930".to_owned();
        let mut real_v6 = "[2001:db8::1]:20170".to_owned();
        resolve_loopback_addr(&mut lo_v4, &mut real_v6).await;
        assert_eq!(lo_v4, "[2001:db8::1]:3930");
    }

    #[tokio::test]
    async fn csd5_tiflash_system_tables_retriever() {
        use std::sync::Mutex;
        use std::time::Duration;
        use tidb_kv::diag::{
            DiagHttpResponse, DiagLockWaitEntry, DiagLogStream, DiagPdMembers, DiagRegionInfo,
            DiagResourceGroup, DiagSearchLogRequest, DiagServerInfoItem, DiagStorage,
            DiagStoreLabel, DiagStoreMeta,
        };
        use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
        use tidb_kv::version::Version;

        struct MockTiFlashStore {
            stores: Vec<DiagStoreMeta>,
            responses: HashMap<String, Vec<u8>>,
            seen_sql: Mutex<Vec<(String, String)>>,
        }
        impl DiagStorage for MockTiFlashStore {
            fn get_all_stores<'a>(&'a self, _: bool) -> KvFuture<'a, Vec<DiagStoreMeta>> {
                let s = self.stores.clone();
                Box::pin(async move { Ok(s) })
            }
            fn get_cached_tikv_stores<'a>(&'a self) -> KvFuture<'a, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_store<'a>(&'a self, _: u64) -> KvFuture<'a, DiagStoreMeta> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn get_region_by_id<'a>(&'a self, _: u64) -> KvFuture<'a, Option<DiagRegionInfo>> {
                Box::pin(async { Ok(None) })
            }
            fn get_members<'a>(&'a self) -> KvFuture<'a, DiagPdMembers> {
                Box::pin(async { Ok(DiagPdMembers::default()) })
            }
            fn pd_http_urls<'a>(&'a self) -> KvFuture<'a, Vec<String>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn pd_http_get<'a>(
                &'a self,
                _: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn http_get_node<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn list_resource_groups<'a>(&'a self) -> KvFuture<'a, Vec<DiagResourceGroup>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_lock_wait_info<'a>(
                &'a self,
                _: &'a str,
                _: Duration,
            ) -> KvFuture<'a, Vec<DiagLockWaitEntry>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_ti_flash_system_table<'a>(
                &'a self,
                store_addr: &'a str,
                sql: &'a str,
                _: Duration,
            ) -> KvFuture<'a, Vec<u8>> {
                self.seen_sql
                    .lock()
                    .unwrap()
                    .push((store_addr.to_owned(), sql.to_owned()));
                let resp = self.responses.get(store_addr).cloned();
                Box::pin(async move {
                    resp.ok_or_else(|| tidb_base::errors::new("unexpected tiflash store"))
                })
            }
            fn fetch_server_info<'a>(
                &'a self,
                _: &'a str,
                _: i32,
                _: Duration,
            ) -> KvFuture<'a, Vec<DiagServerInfoItem>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn search_log<'a>(
                &'a self,
                _: &'a str,
                _: DiagSearchLogRequest,
            ) -> KvFuture<'a, DiagLogStream> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
        }
        impl Storage for MockTiFlashStore {
            fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
                unimplemented!("unused")
            }
            fn get_client(&self) -> Arc<dyn Client> {
                unimplemented!("unused")
            }
            fn close(&self) -> Result<(), Error> {
                Ok(())
            }
            fn uuid(&self) -> String {
                "mock-csd5-tf".to_owned()
            }
            fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
                Box::pin(async { Ok(Version { ver: 1 }) })
            }
            fn name(&self) -> String {
                "mock-csd5-tf".to_owned()
            }
            fn describe(&self) -> String {
                "mock-csd5-tf".to_owned()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
            fn diag_storage(&self) -> Option<&dyn DiagStorage> {
                Some(self)
            }
        }

        let t1 = Arc::new(TableInfo {
            id: 500,
            name: CIStr::new("t_vec"),
            state: StatePublic,
            columns: Some(vec![Arc::new(ColumnInfo {
                id: 7,
                name: CIStr::new("emb"),
                state: StatePublic,
                ..ColumnInfo::default()
            })]),
            indices: Some(vec![Arc::new(tidb_model::IndexInfo {
                id: 3,
                name: CIStr::new("idx_emb"),
                state: StatePublic,
                ..tidb_model::IndexInfo::default()
            })]),
            ..TableInfo::default()
        });
        let mut db = DBInfo {
            id: 1,
            name: CIStr::new("test"),
            state: StatePublic,
            ..DBInfo::default()
        };
        db.deprecated.tables = Some(vec![t1]);
        let mut builder = new_builder(None, None, new_data());
        builder
            .init_with_db_infos(vec![db], Vec::new(), Vec::new(), 1)
            .await
            .unwrap();
        let is = Arc::new(builder.build(u64::MAX).await);

        // 1. No TiFlash stores -> returns 0 rows cleanly.
        let no_tf_store: Arc<dyn Storage> = Arc::new(MockTiFlashStore {
            stores: vec![DiagStoreMeta {
                id: 1,
                address: "127.0.0.1:20160".to_owned(),
                status_address: "127.0.0.1:20180".to_owned(),
                ..DiagStoreMeta::default()
            }],
            responses: HashMap::new(),
            seen_sql: Mutex::new(Vec::new()),
        });
        let tf_tbl = is
            .table_by_name_resident(
                &CIStr::new("INFORMATION_SCHEMA"),
                &CIStr::new(tidb_infoschema::memtables::TableTiFlashTables),
            )
            .unwrap()
            .unwrap();
        let tf_meta = Arc::clone(tf_tbl.meta());
        let tf_cols = tf_meta.columns.as_deref().unwrap_or(&[]).to_vec();
        let mut empty_ret = TiFlashSystemTableRetriever::new(
            Arc::clone(&tf_meta),
            tf_cols.clone(),
            Arc::clone(&is),
            Some(no_tf_store),
            TiFlashSystemTableExtractor::default(),
        );
        assert!(empty_ret.retrieve().await.unwrap().is_empty());

        // 2. TIFLASH_TABLES with extractor filters + JSON parsing + TIFLASH_INSTANCE last col.
        let mut responses = HashMap::new();
        responses.insert(
            "10.0.0.5:3930".to_owned(),
            serde_json::to_vec(&serde_json::json!({
                "meta": [
                    {"name": "tidb_database", "type": "String"},
                    {"name": "tidb_table", "type": "String"},
                    {"name": "table_id", "type": "Int64"},
                    {"name": "delta_rate_rows", "type": "Float64"},
                    {"name": "unknown_future_col", "type": "String"}
                ],
                "data": [
                    ["test", "t_vec", "500", "1.25", "ignored"]
                ]
            }))
            .unwrap(),
        );
        let mock = Arc::new(MockTiFlashStore {
            stores: vec![DiagStoreMeta {
                id: 10,
                address: "0.0.0.0:3930".to_owned(),
                status_address: "10.0.0.5:20292".to_owned(),
                labels: vec![DiagStoreLabel {
                    key: "engine".to_owned(),
                    value: "tiflash".to_owned(),
                }],
                ..DiagStoreMeta::default()
            }],
            responses,
            seen_sql: Mutex::new(Vec::new()),
        });
        let mut ex = TiFlashSystemTableExtractor::default();
        ex.tidb_databases = "\"test\"".to_owned();
        ex.tidb_tables = "\"t_vec\"".to_owned();
        let mut tf_ret = TiFlashSystemTableRetriever::new(
            tf_meta,
            tf_cols,
            Arc::clone(&is),
            Some(Arc::clone(&mock) as Arc<dyn Storage>),
            ex,
        );
        let rows = tf_ret.retrieve().await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0].get_string(), b"test");
        assert_eq!(rows[0][1].get_string(), b"t_vec");
        assert_eq!(rows[0][2].get_int64(), 500);
        assert!((rows[0][9].get_float64() - 1.25).abs() < 1e-12);
        assert_eq!(rows[0].last().unwrap().get_string(), b"10.0.0.5:3930");
        assert!(tf_ret.retrieve().await.unwrap().is_empty());
        {
            let seen = mock.seen_sql.lock().unwrap();
            assert_eq!(
                seen[0].1,
                "SELECT * FROM system.dt_tables WHERE tidb_database IN ('test') AND tidb_table IN ('t_vec') LIMIT 0, 1024"
            );
        }

        // 3. TIFLASH_INDEXES enriches column_name and index_name from local InfoSchema.
        let mut idx_responses = HashMap::new();
        idx_responses.insert(
            "10.0.0.5:3930".to_owned(),
            serde_json::to_vec(&serde_json::json!({
                "meta": [
                    {"name": "tidb_database", "type": "String"},
                    {"name": "tidb_table", "type": "String"},
                    {"name": "table_id", "type": "Int64"},
                    {"name": "column_id", "type": "Int64"},
                    {"name": "index_id", "type": "Int64"},
                    {"name": "index_kind", "type": "String"}
                ],
                "data": [
                    ["test", "t_vec", "500", "7", "3", "VECTOR"]
                ]
            }))
            .unwrap(),
        );
        let idx_store: Arc<dyn Storage> = Arc::new(MockTiFlashStore {
            stores: vec![DiagStoreMeta {
                id: 10,
                address: "10.0.0.5:3930".to_owned(),
                status_address: "10.0.0.5:20292".to_owned(),
                labels: vec![DiagStoreLabel {
                    key: "engine".to_owned(),
                    value: "tiflash".to_owned(),
                }],
                ..DiagStoreMeta::default()
            }],
            responses: idx_responses,
            seen_sql: Mutex::new(Vec::new()),
        });
        let idx_tbl = is
            .table_by_name_resident(
                &CIStr::new("INFORMATION_SCHEMA"),
                &CIStr::new(tidb_infoschema::memtables::TableTiFlashIndexes),
            )
            .unwrap()
            .unwrap();
        let idx_meta = Arc::clone(idx_tbl.meta());
        let idx_cols = idx_meta.columns.as_deref().unwrap_or(&[]).to_vec();
        let mut idx_ret = TiFlashSystemTableRetriever::new(
            idx_meta,
            idx_cols,
            is,
            Some(idx_store),
            TiFlashSystemTableExtractor::default(),
        );
        let idx_rows = idx_ret.retrieve().await.unwrap();
        assert_eq!(idx_rows.len(), 1);
        assert_eq!(idx_rows[0][3].get_string(), b"emb");
        assert_eq!(idx_rows[0][4].get_string(), b"idx_emb");
        assert_eq!(idx_rows[0][7].get_string(), b"VECTOR");
        assert_eq!(idx_rows[0][13].get_string(), b"10.0.0.5:3930");
    }
}
