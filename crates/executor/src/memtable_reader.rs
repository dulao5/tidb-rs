//! go-file: pkg/executor/memtable_reader.go
//! go-file: pkg/executor/builder.go
//!
//! Generic `MemTableReaderExec` executor and `build_mem_table` dispatch (`D12.13`,
//! `specs/D12.13-infoschema-reader/spec.md` §2.2).
//!
//! Dispatches `STATEMENTS_SUMMARY*` tables to [`crate::stmtsummary`] (`D14.2`, zero regression)
//! and all 8 core `INFORMATION_SCHEMA` tables (`SCHEMATA`, `TABLES`, `COLUMNS`, `STATISTICS`,
//! `PARTITIONS`, `TIDB_INDEXES`, `KEY_COLUMN_USAGE`, `REFERENTIAL_CONSTRAINTS`) to
//! [`crate::infoschema_reader::MemTableRetriever`] / [`crate::infoschema_reader::HugeMemTableRetriever`].

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use tidb_base::Error;
use tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied;
use tidb_base::go_args;
use tidb_base::gostd::json::{self as gojson, Value as GoJsonValue};
use tidb_base::gostd::time::{self as gotime, Location};
use tidb_base::mysql;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::mutrow::mut_row_from_types;
use tidb_execdetails::execdetails::RuntimeStats;
use tidb_infoschema::cluster::{
    ClusterTableDeadlocks, ClusterTableMemoryUsage, ClusterTableMemoryUsageOpsHistory,
    ClusterTableProcesslist, ClusterTableSlowLog, ClusterTableTiDBTrx, ClusterTableTrxSummary,
};
use tidb_infoschema::memtables::{
    TableAnalyzeStatus, TableAttributes, TableCharacterSets, TableCheckConstraints,
    TableClientErrorsSummaryByHost, TableClientErrorsSummaryByUser, TableClientErrorsSummaryGlobal,
    TableClusterConfig, TableClusterHardware, TableClusterInfo, TableClusterLoad, TableClusterLog,
    TableClusterSystemInfo, TableCollationCharacterSetApplicability, TableCollations,
    TableColumnPrivileges, TableColumns, TableConstraints, TableDDLJobs, TableDataLockWaits,
    TableDeadlocks, TableEngines, TableInspectionResult, TableInspectionRules,
    TableInspectionSummary, TableKeyColumn, TableKeywords, TableMemoryUsage,
    TableMemoryUsageOpsHistory, TableMetricSummary, TableMetricSummaryByLabel, TableMetricTables,
    TablePartitions, TablePlacementPolicies, TableProcesslist, TableProfiling, TableReferConst,
    TableResourceGroups, TableRunawayWatches, TableSchemaPrivileges, TableSchemata, TableSequences,
    TableSessionVar, TableSlowQuery, TableStatistics, TableStorageStats, TableTablePrivileges,
    TableTables, TableTiDBCheckConstraints, TableTiDBHotRegions, TableTiDBHotRegionsHistory,
    TableTiDBIndexUsage, TableTiDBIndexes, TableTiDBServersInfo, TableTiDBTrx, TableTiFlashIndexes,
    TableTiFlashSegments, TableTiFlashTables, TableTiKVRegionPeers, TableTiKVRegionStatus,
    TableTiKVStoreStatus, TableTrxSummary, TableUserAttributes, TableUserPrivileges,
    TableVariablesInfo, TableViews, get_data_from_session_variables,
    is_empty_information_schema_table,
};
use tidb_kv::diag::{
    DiagLogMessage, DiagLogStream, DiagSearchLogRequest, DiagServerInfoItem, DiagStorage,
};
use tidb_memory::tracker::new_tracker;
use tidb_model::{ColumnInfo, TableInfo};
use tidb_planner::PhysicalPlan;
use tidb_planner::core::memtable_predicate_extractor::{
    ClusterLogTableExtractor, ClusterTableExtractor, HotRegionsHistoryTableExtractor,
    InspectionResultTableExtractor, InspectionRuleTableExtractor, InspectionSummaryTableExtractor,
    MetricSummaryTableExtractor, MetricTableExtractor, SlowQueryExtractor,
    TableStorageStatsExtractor, TiFlashSystemTableExtractor, TikvRegionPeersExtractor,
};
use tidb_planner::core::physical_plans::PhysicalMemTable;
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_sessionctx::variable::session::{
    InspectionTableCache, InspectionTableSnapshot, SessionVars,
};
use tidb_sessionctx::variable::varsutil::tidb_opt_on;
use tidb_store::driver::helper::{
    Helper, HistoryHotRegion, HistoryHotRegions, HistoryHotRegionsRequest, PdRegionInfo,
    RegionTableInfo, TableInfoWithKeyRange, fetch_history_hot_regions_from_node,
};
use tidb_types::datum::{
    Datum, new_float64_datum, new_int_datum, new_string_datum, new_time_datum,
};
use tidb_types::time::{from_go_time, new_time};

use crate::cluster_info::{
    ClusterServerInfo, ClusterTopologyInput, INTERNAL_HTTP_TIMEOUT, filter_cluster_server_info,
    get_cluster_server_info,
};

use crate::exec::ExecCtx;
use crate::glue::{InfoSchemaRef, SessionContext};
use crate::infoschema_reader::{
    DDLJobsReaderExec, DataLockWaitsTableRetriever, DeadlocksTableRetriever, HugeMemTableRetriever,
    MemTableRetriever, TableStorageStatsRetriever, TiDBTrxTableRetriever,
    TiFlashSystemTableRetriever, adjust_columns, build_runaway_watches_rows,
    build_servers_info_rows, build_user_attributes_rows, build_variables_info_rows,
};
use crate::inspection_common::InspectionRuleRetriever;
use crate::inspection_result::InspectionResultRetriever;
use crate::inspection_summary::InspectionSummaryRetriever;
use crate::internal::exec::executor::{
    self as exec, BaseExecutorV2, Executor, new_base_executor_v2,
};
use crate::metrics_reader::{
    MetricRetriever, MetricsSummaryByLabelRetriever, MetricsSummaryRetriever,
};
use crate::show_ddl_jobs::DDLJobRetriever;
use crate::slow_query::{SlowQueryExtractInput, SlowQueryRetriever, SlowQuerySessionInput};
use crate::stmtsummary::{
    DummyRetriever, StmtSummaryRetriever, StmtSummaryRetrieverV2,
    build_stmt_summary_retriever_from_plan, is_stmt_summary_table,
};

/// `dummyCloser` (`pkg/executor/memtable_reader.go:61-65`) embedded by retrievers that need
/// no close cleanup or custom runtime stats.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct DummyCloser;

impl DummyCloser {
    // go: dummyCloser.close L1
    pub(crate) fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }

    // go: dummyCloser.getRuntimeStats L1
    pub(crate) fn get_runtime_stats(&self) -> Option<Box<dyn RuntimeStats>> {
        None
    }
}

/// The retriever of a memory table (`memTableRetriever`).
pub(crate) enum Retriever {
    /// `dummyRetriever`: the `WHERE` clause is always false.
    Dummy(DummyRetriever),
    /// `stmtSummaryRetriever` (`D14.2`).
    StmtSummary(StmtSummaryRetriever),
    /// `stmtSummaryRetrieverV2` (`D14.3` persistent statements summary v2).
    StmtSummaryV2(Box<StmtSummaryRetrieverV2>),
    /// `memtableRetriever` (`D12.13`).
    MemTable(Box<MemTableRetriever>),
    /// `hugeMemTableRetriever` (`D12.13` `IS4`: `INFORMATION_SCHEMA.COLUMNS`).
    HugeMemTable(Box<HugeMemTableRetriever>),
    /// `tidbTrxTableRetriever` (`D12.13` `RL3`: `INFORMATION_SCHEMA.TIDB_TRX`).
    TiDBTrx(Box<TiDBTrxTableRetriever>),
    /// `deadlocksTableRetriever` (`D12.13` `RL4`: `INFORMATION_SCHEMA.DEADLOCKS`).
    Deadlocks(Box<DeadlocksTableRetriever>),
    /// `dataLockWaitsTableRetriever` (`D12.13` `CSD5`: `INFORMATION_SCHEMA.DATA_LOCK_WAITS`).
    DataLockWaits(Box<DataLockWaitsTableRetriever>),
    /// `TiFlashSystemTableRetriever` (`D12.13` `CSD5`: `INFORMATION_SCHEMA.TIFLASH_{TABLES,SEGMENTS,INDEXES}`).
    TiFlashSystemTable(Box<TiFlashSystemTableRetriever>),
    /// `clusterConfigRetriever` (`D12.13` `CSD6`: `INFORMATION_SCHEMA.CLUSTER_CONFIG`).
    ClusterConfig(Box<ClusterConfigRetriever>),
    /// `tikvRegionPeersRetriever` (`D12.13` `CSD2b`: `INFORMATION_SCHEMA.TIKV_REGION_PEERS`).
    TikvRegionPeers(Box<TikvRegionPeersRetriever>),
    /// `tableStorageStatsRetriever` (`D12.13` `CSD2b`: `INFORMATION_SCHEMA.TABLE_STORAGE_STATS`).
    TableStorageStats(Box<TableStorageStatsRetriever>),
    /// `hotRegionsHistoryRetriver` (`D12.13` `CSD4`: `INFORMATION_SCHEMA.TIDB_HOT_REGIONS_HISTORY`).
    HotRegionsHistory(Box<HotRegionsHistoryRetriever>),
    /// `clusterServerInfoRetriever` (`D12.13` `CSD7a`: `CLUSTER_{LOAD,HARDWARE,SYSTEMINFO}`).
    ClusterServerInfo(Box<ClusterServerInfoRetriever>),
    /// `clusterLogRetriever` (`D12.13` `CSD7a`: `INFORMATION_SCHEMA.CLUSTER_LOG`).
    ClusterLog(Box<ClusterLogRetriever>),
    /// `slowQueryRetriever` (`D14.2` `O-3a`/`O-3b`: `SLOW_QUERY` / `CLUSTER_SLOW_QUERY`).
    SlowQuery(Box<SlowQueryRetriever>),
    /// `MetricRetriever` (`D12.15` P3: `METRICS_SCHEMA.*`).
    Metric(Box<MetricRetriever>),
    /// `MetricsSummaryRetriever` (`D12.15` P3: `INFORMATION_SCHEMA.METRICS_SUMMARY`).
    MetricsSummary(Box<MetricsSummaryRetriever>),
    /// `MetricsSummaryByLabelRetriever` (`D12.15` P3: `INFORMATION_SCHEMA.METRICS_SUMMARY_BY_LABEL`).
    MetricsSummaryByLabel(Box<MetricsSummaryByLabelRetriever>),
    /// `inspectionRuleRetriever` (`D12.15` P4: `INFORMATION_SCHEMA.INSPECTION_RULES`).
    InspectionRule(Box<InspectionRuleRetriever>),
    /// `inspectionSummaryRetriever` (`D12.15` P4: `INFORMATION_SCHEMA.INSPECTION_SUMMARY`).
    InspectionSummary(Box<InspectionSummaryRetriever>),
    /// `inspectionResultRetriever` (`D12.15` P5: `INFORMATION_SCHEMA.INSPECTION_RESULT`).
    InspectionResult(Box<InspectionResultRetriever>),
    /// `PerfSchemaRetriever` (`D06.6` S2: `PERFORMANCE_SCHEMA.*`).
    PerfSchema(Box<crate::perfschema_reader::PerfSchemaRetriever>),
    /// Test-only retriever double for verifying `MemTableReaderExec.Close` stats registration.
    #[cfg(test)]
    CustomStats {
        stats: Option<Box<dyn RuntimeStats>>,
        closed: Arc<std::sync::atomic::AtomicBool>,
        close_err: Option<String>,
    },
    /// Test-only retriever double for verifying `InspectionTableCache` behavior in `Next`.
    #[cfg(test)]
    CustomCacheable {
        calls: Arc<std::sync::atomic::AtomicUsize>,
        result: Result<Vec<Vec<Datum>>, Error>,
        returned: bool,
    },
}

impl Retriever {
    // glue: memTableRetriever.close dispatch
    async fn close(&mut self) -> Result<(), Error> {
        match self {
            Retriever::Dummy(_)
            | Retriever::StmtSummary(_)
            | Retriever::MemTable(_)
            | Retriever::HugeMemTable(_)
            | Retriever::TiDBTrx(_)
            | Retriever::Deadlocks(_)
            | Retriever::DataLockWaits(_)
            | Retriever::TiFlashSystemTable(_)
            | Retriever::ClusterConfig(_)
            | Retriever::TikvRegionPeers(_)
            | Retriever::TableStorageStats(_)
            | Retriever::HotRegionsHistory(_)
            | Retriever::ClusterServerInfo(_)
            | Retriever::Metric(_)
            | Retriever::MetricsSummary(_)
            | Retriever::MetricsSummaryByLabel(_)
            | Retriever::InspectionRule(_)
            | Retriever::InspectionSummary(_)
            | Retriever::InspectionResult(_)
            | Retriever::PerfSchema(_) => DummyCloser.close(),
            Retriever::ClusterLog(r) => r.close(),
            Retriever::SlowQuery(r) => r.close().await,
            Retriever::StmtSummaryV2(r) => r.close_async().await,
            #[cfg(test)]
            Retriever::CustomStats {
                closed, close_err, ..
            } => {
                closed.store(true, std::sync::atomic::Ordering::SeqCst);
                match close_err.take() {
                    Some(msg) => Err(tidb_base::errors::new(msg)),
                    None => Ok(()),
                }
            }
            #[cfg(test)]
            Retriever::CustomCacheable { .. } => DummyCloser.close(),
        }
    }

    // glue: memTableRetriever.getRuntimeStats dispatch
    fn get_runtime_stats(&self) -> Option<Box<dyn RuntimeStats>> {
        match self {
            Retriever::Dummy(_)
            | Retriever::StmtSummary(_)
            | Retriever::MemTable(_)
            | Retriever::HugeMemTable(_)
            | Retriever::TiDBTrx(_)
            | Retriever::Deadlocks(_)
            | Retriever::DataLockWaits(_)
            | Retriever::TiFlashSystemTable(_)
            | Retriever::ClusterConfig(_)
            | Retriever::TikvRegionPeers(_)
            | Retriever::TableStorageStats(_)
            | Retriever::HotRegionsHistory(_)
            | Retriever::ClusterServerInfo(_)
            | Retriever::Metric(_)
            | Retriever::MetricsSummary(_)
            | Retriever::MetricsSummaryByLabel(_)
            | Retriever::InspectionRule(_)
            | Retriever::InspectionSummary(_)
            | Retriever::InspectionResult(_)
            | Retriever::PerfSchema(_) => DummyCloser.get_runtime_stats(),
            Retriever::ClusterLog(r) => r.get_runtime_stats(),
            Retriever::SlowQuery(r) => r.get_runtime_stats(),
            Retriever::StmtSummaryV2(r) => r.get_runtime_stats(),
            #[cfg(test)]
            Retriever::CustomStats { stats, .. } => stats.as_ref().map(|s| s.clone_stats()),
            #[cfg(test)]
            Retriever::CustomCacheable { .. } => DummyCloser.get_runtime_stats(),
        }
    }
}

/// MemTableReaderExec executes memTable information retrieving from the MemTable components.
pub struct MemTableReaderExec {
    base: BaseExecutorV2,
    table: Arc<TableInfo>,
    retriever: Retriever,
    /// Shared per-statement inspection table cache captured from `SessionVars` in
    /// `build_mem_table` (`None` outside inspection mode, N2).
    inspection_table_cache: Option<InspectionTableCache>,
    /// Indicates whether this executor has already served rows from `inspection_table_cache`.
    cache_retrieved: bool,
}

impl MemTableReaderExec {
    // glue: MemTableReaderExec constructor capturing InspectionTableCache from SessionVars (N2)
    fn new(
        vars: &SessionVars,
        sql_killer: &Arc<tidb_memory::sqlkiller::SqlKiller>,
        schema: Option<tidb_expression::Schema>,
        id: isize,
        table: Arc<TableInfo>,
        retriever: Retriever,
    ) -> Self {
        Self {
            base: new_base_executor_v2(vars, sql_killer, schema, id, Vec::new()),
            table,
            retriever,
            inspection_table_cache: vars.inspection_table_cache.as_ref().map(Arc::clone),
            cache_retrieved: false,
        }
    }

    // glue: memTableRetriever.retrieve dispatch
    async fn retrieve_rows(&mut self, ctx: &ExecCtx) -> Result<Vec<Vec<Datum>>, Error> {
        match &mut self.retriever {
            Retriever::Dummy(r) => r.retrieve(),
            Retriever::StmtSummary(r) => r.retrieve(),
            Retriever::StmtSummaryV2(r) => r.retrieve().await,
            Retriever::MemTable(r) => r.retrieve_with_stmt(Some(ctx.stmt.as_ref())).await,
            Retriever::HugeMemTable(r) => r.retrieve(ctx),
            Retriever::TiDBTrx(r) => r.retrieve().await,
            Retriever::Deadlocks(r) => r.retrieve().await,
            Retriever::DataLockWaits(r) => r.retrieve().await,
            Retriever::TiFlashSystemTable(r) => r.retrieve().await,
            Retriever::TikvRegionPeers(r) => r.retrieve().await,
            Retriever::TableStorageStats(r) => r.retrieve().await,
            Retriever::HotRegionsHistory(r) => r.retrieve(ctx).await,
            Retriever::ClusterServerInfo(r) => r.retrieve(Some(ctx.stmt.as_ref())).await,
            Retriever::ClusterLog(r) => r.retrieve(Some(ctx.stmt.as_ref())).await,
            Retriever::ClusterConfig(r) => r.retrieve(Some(ctx.stmt.as_ref())).await,
            Retriever::SlowQuery(r) => r.retrieve(ctx).await,
            Retriever::Metric(r) => r.retrieve().await,
            Retriever::MetricsSummary(r) => r.retrieve(Some(ctx.stmt.as_ref())).await,
            Retriever::MetricsSummaryByLabel(r) => r.retrieve(Some(ctx.stmt.as_ref())).await,
            Retriever::InspectionRule(r) => r.retrieve(),
            Retriever::InspectionSummary(r) => r.retrieve(Some(ctx.stmt.as_ref())).await,
            Retriever::InspectionResult(r) => r.retrieve(Some(ctx.stmt.as_ref())).await,
            Retriever::PerfSchema(r) => r.retrieve(Some(ctx.stmt.as_ref())).await,
            #[cfg(test)]
            Retriever::CustomStats { .. } => Ok(Vec::new()),
            #[cfg(test)]
            Retriever::CustomCacheable {
                calls,
                result,
                returned,
            } => {
                if *returned {
                    return Ok(Vec::new());
                }
                *returned = true;
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                result.clone()
            }
        }
    }

    /// `MemTableReaderExec.isInspectionCacheableTable` (`pkg/executor/memtable_reader.go:83-94`).
    // go: MemTableReaderExec.isInspectionCacheableTable L1
    pub fn is_inspection_cacheable_table(&self, tbl_name: &str) -> bool {
        tbl_name == TableClusterConfig.to_ascii_lowercase()
            || tbl_name == TableClusterInfo.to_ascii_lowercase()
            || tbl_name == TableClusterSystemInfo.to_ascii_lowercase()
            || tbl_name == TableClusterLoad.to_ascii_lowercase()
            || tbl_name == TableClusterHardware.to_ascii_lowercase()
    }
}

/// Whether `table_name_o` is served by `MemTableRetriever` (`IS2` + `IS3` + `SM1`–`SM4` + `RL1`).
// glue: dispatch table check in executorBuilder.buildMemTable
fn is_ported_infoschema_table(table_name_o: &str) -> bool {
    matches!(
        table_name_o,
        TableSchemata
            | TableTables
            | TableStatistics
            | TablePartitions
            | TableTiDBIndexes
            | TableKeyColumn
            | TableReferConst
            | TableEngines
            | TableCharacterSets
            | TableCollations
            | TableCollationCharacterSetApplicability
            | TableProfiling
            | TableVariablesInfo
            | TableSessionVar
            | TableKeywords
            | TableViews
            | TableSequences
            | TableConstraints
            | TableCheckConstraints
            | TableTiDBCheckConstraints
            | TablePlacementPolicies
            | TableUserPrivileges
            | TableSchemaPrivileges
            | TableTablePrivileges
            | TableColumnPrivileges
            | TableUserAttributes
            | TableProcesslist
            | ClusterTableProcesslist
            | TableMemoryUsage
            | ClusterTableMemoryUsage
            | TableMemoryUsageOpsHistory
            | ClusterTableMemoryUsageOpsHistory
            | TableClientErrorsSummaryGlobal
            | TableClientErrorsSummaryByUser
            | TableClientErrorsSummaryByHost
            | TableTrxSummary
            | ClusterTableTrxSummary
            | TableRunawayWatches
            | TableMetricTables
            | TableTiDBServersInfo
            | TableTiKVStoreStatus
            | TableTiKVRegionStatus
            | TableTiDBHotRegions
            | TableClusterInfo
            | TableAnalyzeStatus
            | TableAttributes
            | TableResourceGroups
    )
}

// glue: prefetches etcd-backed TiDB/TiProxy/TiCDC topology in build_mem_table / build_show (N2)
pub(crate) async fn fetch_cluster_topology(
    sctx: &mut dyn SessionContext,
) -> Result<ClusterTopologyInput, Error> {
    let tidb_nodes = sctx.fetch_all_server_info().await?;
    let tiproxy_nodes = sctx.fetch_tiproxy_server_info().await?;
    let ticdc_nodes = sctx.fetch_ticdc_server_info().await?;
    Ok(ClusterTopologyInput {
        tidb_nodes,
        tiproxy_nodes,
        ticdc_nodes,
    })
}

/// `executorBuilder.buildMemTable` (`pkg/executor/builder.go`).
///
/// Lazy transaction activation (`sctx.activate_txn()`) and session context capture happen here,
/// before `Executor::open`, because `open(&mut self, _ctx: &ExecCtx)` does not hold the session
/// (N2).
// go: executorBuilder.buildMemTable L2 (D12.13 IS/SM/RL/CSD, D14.2/D14.3 statements_summary & slow_query, and D12.15 METRICS_SCHEMA/METRICS_SUMMARY*/INSPECTION_* implemented)
pub async fn build_mem_table(
    sctx: &mut dyn SessionContext,
    v: &PhysicalMemTable,
) -> Result<Box<dyn Executor>, Error> {
    let name_l = v.table.name.l.as_str();
    if is_stmt_summary_table(name_l) {
        let retriever = build_stmt_summary_retriever_from_plan(sctx, v)?;
        let vars = sctx.get_session_vars();
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if is_ported_infoschema_table(&v.table.name.o) {
        // Align with Go MemTableReaderExec.Open (`memtable_reader.go:105-108`):
        // activate an already-valid lazy transaction so SELECT ... FROM INFORMATION_SCHEMA.*
        // holds a valid StartTS and blocks GC.
        if sctx.txn_valid_and_internal().0 {
            sctx.activate_txn().await?;
        }
        let is = sctx
            .get_txn_info_schema()
            .or_else(|| sctx.get_info_schema())
            .ok_or_else(|| tidb_base::errors::new("InfoSchema is not available"))?;
        let plan_ctx = sctx.get_plan_ctx();
        let precomputed_rows = if v.table.name.o.as_str() == TableVariablesInfo {
            let sees_restricted = crate::glue::sees_restricted_sys_vars(sctx);
            Some(build_variables_info_rows(
                sctx.get_session_vars_mut(),
                sees_restricted,
            ))
        } else if v.table.name.o.as_str() == TableSessionVar {
            let sees_restricted = crate::glue::sees_restricted_sys_vars(sctx);
            Some(get_data_from_session_variables(
                sctx.get_session_vars_mut(),
                sees_restricted,
            )?)
        } else if v.table.name.o.as_str() == TableUserAttributes {
            let raw_rows = sctx.fetch_user_attributes().await?;
            let vars = sctx.get_session_vars();
            Some(build_user_attributes_rows(
                raw_rows,
                vars.user.as_ref(),
                &vars.active_roles,
                plan_ctx.privilege_manager.as_deref(),
            ))
        } else if v.table.name.o.as_str() == TableRunawayWatches {
            let raw_rows = sctx.fetch_runaway_watches().await?;
            Some(build_runaway_watches_rows(raw_rows))
        } else if v.table.name.o.as_str() == TableTiDBServersInfo {
            let servers = sctx.fetch_all_server_info().await?;
            let hide_ip = crate::glue::hides_instance_details(
                plan_ctx.privilege_manager.as_deref(),
                &sctx.get_session_vars().active_roles,
            );
            Some(build_servers_info_rows(servers, hide_ip))
        } else {
            None
        };
        let cluster_topo = if v.table.name.o.as_str() == TableClusterInfo {
            let has_process_priv = tidb_planner::core::logical_plan_builder::has_priv(
                plan_ctx.privilege_manager.as_deref(),
                &sctx.get_session_vars().active_roles,
                tidb_base::mysql::ProcessPriv,
            );
            if has_process_priv {
                Some(fetch_cluster_topology(sctx).await?)
            } else {
                Some(ClusterTopologyInput::default())
            }
        } else {
            None
        };
        let analyze_jobs = if v.table.name.o.as_str() == TableAnalyzeStatus {
            Some(sctx.fetch_analyze_jobs().await?)
        } else {
            None
        };
        let store = sctx.get_store();
        let domain_is = sctx.get_domain_info_schema();
        let session_manager = sctx.session_manager();
        let memory_usage_snapshot = matches!(
            v.table.name.o.as_str(),
            TableMemoryUsage | ClusterTableMemoryUsage
        )
        .then(|| sctx.memory_usage_snapshot());
        let memory_usage_ops_history = matches!(
            v.table.name.o.as_str(),
            TableMemoryUsageOpsHistory | ClusterTableMemoryUsageOpsHistory
        )
        .then(|| sctx.memory_usage_ops_history());
        let instance_addr = if matches!(
            v.table.name.o.as_str(),
            ClusterTableProcesslist
                | ClusterTableTrxSummary
                | ClusterTableMemoryUsage
                | ClusterTableMemoryUsageOpsHistory
        ) {
            Some(sctx.get_instance_addr()?)
        } else {
            None
        };
        let vars = sctx.get_session_vars();
        let time_zone = vars
            .time_zone
            .as_ref()
            .map(Arc::clone)
            .unwrap_or_else(tidb_base::gostd::time::local);
        let stmt_time_zone = vars.stmt_ctx().time_zone();
        let (prof_val, prof_ok) = vars.get_system_var("profiling");
        let profiling_enabled = prof_ok && tidb_opt_on(&prof_val);
        let mem_tracker = new_tracker(v.id() as isize, -1);
        if let Some(parent) = &vars.stmt_ctx().mem_tracker {
            mem_tracker.attach_to(parent)?;
        }
        let retriever = Retriever::MemTable(Box::new(
            MemTableRetriever::new(
                Arc::clone(&v.table),
                v.columns.clone(),
                v.extractor.as_ref().map(|e| e.clone_box()),
                is,
                plan_ctx.privilege_manager,
                vars.active_roles.clone(),
                plan_ctx.stats_handle,
                time_zone,
                Some(mem_tracker),
                profiling_enabled,
                precomputed_rows,
            )
            .with_user(vars.user.clone())
            .with_instance_addr(instance_addr)
            .with_runtime_local(
                session_manager,
                stmt_time_zone,
                memory_usage_snapshot,
                memory_usage_ops_history,
            )
            .with_storage(store.clone(), domain_is)
            .with_cluster_context(store, cluster_topo)
            .with_analyze_jobs(analyze_jobs),
        ));
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if v.table.name.o.as_str() == TableColumns {
        if sctx.txn_valid_and_internal().0 {
            sctx.activate_txn().await?;
        }
        let is = sctx
            .get_txn_info_schema()
            .or_else(|| sctx.get_info_schema())
            .ok_or_else(|| tidb_base::errors::new("InfoSchema is not available"))?;
        let view_is = sctx
            .get_domain_info_schema()
            .or_else(|| sctx.get_info_schema())
            .unwrap_or_else(|| Arc::clone(&is));
        let plan_ctx = sctx.get_plan_ctx();
        let expr_ctx = sctx.get_expr_ctx();
        let (active_roles, time_zone, parse_opts) = {
            let vars = sctx.get_session_vars();
            let tz = vars
                .time_zone
                .as_ref()
                .map(Arc::clone)
                .unwrap_or_else(tidb_base::gostd::time::local);
            (vars.active_roles.clone(), tz, vars.parse_options(false))
        };
        let retriever = Retriever::HugeMemTable(Box::new(
            HugeMemTableRetriever::build(
                Arc::clone(&v.table),
                v.columns.clone(),
                v.extractor.as_ref().map(|e| e.clone_box()),
                is,
                view_is,
                plan_ctx.privilege_manager,
                active_roles,
                expr_ctx,
                time_zone,
                parse_opts,
            )
            .await?,
        ));
        let vars = sctx.get_session_vars();
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if matches!(v.table.name.o.as_str(), TableTiDBTrx | ClusterTableTiDBTrx) {
        if sctx.txn_valid_and_internal().0 {
            sctx.activate_txn().await?;
        }
        let instance_addr = if v.table.name.o.as_str() == ClusterTableTiDBTrx {
            Some(sctx.get_instance_addr()?)
        } else {
            None
        };
        let plan_ctx = sctx.get_plan_ctx();
        let session_manager = sctx.session_manager();
        let vars = sctx.get_session_vars();
        let retriever = Retriever::TiDBTrx(Box::new(
            TiDBTrxTableRetriever::new(
                v.columns.clone(),
                session_manager,
                plan_ctx.privilege_manager,
                vars.active_roles.clone(),
                vars.user.clone(),
            )
            .with_instance_addr(instance_addr),
        ));
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if v.table.name.o.as_str() == TableDDLJobs {
        let is = sctx
            .get_txn_info_schema()
            .or_else(|| sctx.get_info_schema())
            .ok_or_else(|| tidb_base::errors::new("InfoSchema is not available"))?;
        let plan_ctx = sctx.get_plan_ctx();
        let store = sctx.get_store();
        let vars = sctx.get_session_vars();
        let time_zone = vars
            .time_zone
            .as_ref()
            .map(Arc::clone)
            .unwrap_or_else(tidb_base::gostd::time::local);
        let ddl_job_retriever =
            DDLJobRetriever::new(time_zone, v.extractor.as_ref().map(|e| e.clone_box()));
        return Ok(Box::new(DDLJobsReaderExec::new(
            new_base_executor_v2(
                vars,
                &sctx.sql_killer(),
                Some(v.schema().clone()),
                v.id() as isize,
                Vec::new(),
            ),
            ddl_job_retriever,
            is,
            store,
            plan_ctx.privilege_manager,
            vars.active_roles.clone(),
        )));
    }

    if matches!(
        v.table.name.o.as_str(),
        TableDeadlocks | ClusterTableDeadlocks
    ) {
        let is = sctx
            .get_txn_info_schema()
            .or_else(|| sctx.get_info_schema())
            .ok_or_else(|| tidb_base::errors::new("InfoSchema is not available"))?;
        let instance_addr = if v.table.name.o.as_str() == ClusterTableDeadlocks {
            Some(sctx.get_instance_addr()?)
        } else {
            None
        };
        let plan_ctx = sctx.get_plan_ctx();
        let vars = sctx.get_session_vars();
        let has_process_priv = tidb_planner::core::logical_plan_builder::has_priv(
            plan_ctx.privilege_manager.as_deref(),
            &vars.active_roles,
            tidb_base::mysql::ProcessPriv,
        );
        let retriever = Retriever::Deadlocks(Box::new(
            DeadlocksTableRetriever::new(
                Arc::clone(&v.table),
                v.columns.clone(),
                is,
                has_process_priv,
            )
            .with_instance_addr(instance_addr),
        ));
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if v.table.name.o.as_str() == TableDataLockWaits {
        let is = sctx
            .get_txn_info_schema()
            .or_else(|| sctx.get_info_schema())
            .ok_or_else(|| tidb_base::errors::new("InfoSchema is not available"))?;
        let domain_is = sctx.get_domain_info_schema();
        let store = sctx.get_store();
        let plan_ctx = sctx.get_plan_ctx();
        let kv_vars = sctx.get_dist_sql_ctx().kv_vars.clone();
        let vars = sctx.get_session_vars();
        let has_process_priv = tidb_planner::core::logical_plan_builder::has_priv(
            plan_ctx.privilege_manager.as_deref(),
            &vars.active_roles,
            tidb_base::mysql::ProcessPriv,
        );
        let retriever = Retriever::DataLockWaits(Box::new(DataLockWaitsTableRetriever::new(
            Arc::clone(&v.table),
            v.columns.clone(),
            is,
            domain_is,
            store,
            has_process_priv,
            vars.user.clone(),
            kv_vars,
        )));
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if matches!(
        v.table.name.o.as_str(),
        TableTiFlashTables | TableTiFlashSegments | TableTiFlashIndexes
    ) {
        let is = sctx
            .get_txn_info_schema()
            .or_else(|| sctx.get_info_schema())
            .ok_or_else(|| tidb_base::errors::new("InfoSchema is not available"))?;
        let store = sctx.get_store();
        let extractor = v
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<TiFlashSystemTableExtractor>())
            .cloned()
            .unwrap_or_default();
        let vars = sctx.get_session_vars();
        let retriever = Retriever::TiFlashSystemTable(Box::new(TiFlashSystemTableRetriever::new(
            Arc::clone(&v.table),
            v.columns.clone(),
            is,
            store,
            extractor,
        )));
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if v.table.name.o.as_str() == TableClusterConfig {
        if sctx.txn_valid_and_internal().0 {
            sctx.activate_txn().await?;
        }
        let plan_ctx = sctx.get_plan_ctx();
        let extractor = v
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<ClusterTableExtractor>())
            .cloned()
            .unwrap_or_default();
        let has_config_priv = tidb_planner::core::logical_plan_builder::has_priv(
            plan_ctx.privilege_manager.as_deref(),
            &sctx.get_session_vars().active_roles,
            tidb_base::mysql::ConfigPriv,
        );
        let cluster_topo = if !extractor.skip_request && has_config_priv {
            fetch_cluster_topology(sctx).await?
        } else {
            ClusterTopologyInput::default()
        };
        let store = sctx.get_store();
        let vars = sctx.get_session_vars();
        let retriever = Retriever::ClusterConfig(Box::new(ClusterConfigRetriever::new(
            extractor,
            has_config_priv,
            cluster_topo,
            store,
        )));
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if v.table.name.o.as_str() == TableTiKVRegionPeers {
        if sctx.txn_valid_and_internal().0 {
            sctx.activate_txn().await?;
        }
        let extractor = v
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<TikvRegionPeersExtractor>())
            .cloned()
            .unwrap_or_default();
        let store = sctx.get_store();
        let vars = sctx.get_session_vars();
        let retriever =
            Retriever::TikvRegionPeers(Box::new(TikvRegionPeersRetriever::new(extractor, store)));
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if v.table.name.o.as_str() == TableStorageStats {
        if sctx.txn_valid_and_internal().0 {
            sctx.activate_txn().await?;
        }
        let is = sctx
            .get_txn_info_schema()
            .or_else(|| sctx.get_info_schema())
            .ok_or_else(|| tidb_base::errors::new("InfoSchema is not available"))?;
        let plan_ctx = sctx.get_plan_ctx();
        let store = sctx.get_store();
        let extractor = v
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<TableStorageStatsExtractor>())
            .cloned()
            .unwrap_or_default();
        let vars = sctx.get_session_vars();
        let retriever = Retriever::TableStorageStats(Box::new(TableStorageStatsRetriever::new(
            Arc::clone(&v.table),
            v.columns.clone(),
            extractor,
            is,
            plan_ctx.privilege_manager,
            vars.active_roles.clone(),
            store,
        )));
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if v.table.name.o.as_str() == TableTiDBHotRegionsHistory {
        if sctx.txn_valid_and_internal().0 {
            sctx.activate_txn().await?;
        }
        let is = sctx
            .get_txn_info_schema()
            .or_else(|| sctx.get_info_schema())
            .ok_or_else(|| tidb_base::errors::new("InfoSchema is not available"))?;
        let plan_ctx = sctx.get_plan_ctx();
        let store = sctx.get_store();
        let vars = sctx.get_session_vars();
        let has_process_priv = tidb_planner::core::logical_plan_builder::has_priv(
            plan_ctx.privilege_manager.as_deref(),
            &vars.active_roles,
            mysql::ProcessPriv,
        );
        let time_zone = vars
            .time_zone
            .as_ref()
            .map(Arc::clone)
            .unwrap_or_else(gotime::local);
        let extractor = v
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<HotRegionsHistoryTableExtractor>())
            .cloned()
            .unwrap_or_default();
        let retriever = Retriever::HotRegionsHistory(Box::new(HotRegionsHistoryRetriever::new(
            Arc::clone(&v.table),
            v.columns.clone(),
            extractor,
            is,
            store,
            has_process_priv,
            time_zone,
        )));
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if matches!(
        v.table.name.o.as_str(),
        TableClusterLoad | TableClusterHardware | TableClusterSystemInfo
    ) {
        if sctx.txn_valid_and_internal().0 {
            sctx.activate_txn().await?;
        }
        let plan_ctx = sctx.get_plan_ctx();
        let extractor = v
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<ClusterTableExtractor>())
            .cloned()
            .unwrap_or_default();
        let (server_info_type, req_priv) =
            cluster_server_info_type_and_priv(v.table.name.o.as_str());
        let has_req_priv = tidb_planner::core::logical_plan_builder::has_priv(
            plan_ctx.privilege_manager.as_deref(),
            &sctx.get_session_vars().active_roles,
            req_priv,
        );
        let cluster_topo = if has_req_priv && !extractor.skip_request {
            fetch_cluster_topology(sctx).await?
        } else {
            ClusterTopologyInput::default()
        };
        let store = sctx.get_store();
        let vars = sctx.get_session_vars();
        let retriever = Retriever::ClusterServerInfo(Box::new(ClusterServerInfoRetriever::new(
            Arc::clone(&v.table),
            v.columns.clone(),
            extractor,
            server_info_type,
            has_req_priv,
            cluster_topo,
            store,
        )));
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if v.table.name.o.as_str() == TableClusterLog {
        if sctx.txn_valid_and_internal().0 {
            sctx.activate_txn().await?;
        }
        let plan_ctx = sctx.get_plan_ctx();
        let extractor = v
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<ClusterLogTableExtractor>())
            .cloned()
            .unwrap_or_default();
        let has_process_priv = tidb_planner::core::logical_plan_builder::has_priv(
            plan_ctx.privilege_manager.as_deref(),
            &sctx.get_session_vars().active_roles,
            tidb_base::mysql::ProcessPriv,
        );
        let cluster_topo = if !extractor.skip_request && has_process_priv {
            fetch_cluster_topology(sctx).await?
        } else {
            ClusterTopologyInput::default()
        };
        let store = sctx.get_store();
        let vars = sctx.get_session_vars();
        let retriever = Retriever::ClusterLog(Box::new(ClusterLogRetriever::new(
            Arc::clone(&v.table),
            v.columns.clone(),
            extractor,
            has_process_priv,
            cluster_topo,
            store,
        )));
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if v.table.name.o.eq_ignore_ascii_case(TableSlowQuery)
        || v.table.name.o.eq_ignore_ascii_case(ClusterTableSlowLog)
    {
        if sctx.txn_valid_and_internal().0 {
            sctx.activate_txn().await?;
        }
        let need_instance = v.table.name.o.eq_ignore_ascii_case(ClusterTableSlowLog);
        let plan_ctx = sctx.get_plan_ctx();
        let has_process_priv = tidb_planner::core::logical_plan_builder::has_priv(
            plan_ctx.privilege_manager.as_deref(),
            &sctx.get_session_vars().active_roles,
            mysql::ProcessPriv,
        );
        let mem_tracker = new_tracker(v.id() as isize, -1);
        if let Some(stmt_tracker) = sctx.get_session_vars().stmt_ctx().mem_tracker.as_ref() {
            let _ = mem_tracker.attach_to(stmt_tracker);
        }
        let session_input = SlowQuerySessionInput::from_session(
            sctx,
            has_process_priv,
            need_instance,
            Some(mem_tracker),
        )?;
        let extract_input = v
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<SlowQueryExtractor>())
            .map(|ex| SlowQueryExtractInput {
                skip_request: ex.skip_request,
                time_ranges: ex
                    .time_ranges
                    .iter()
                    .map(|tr| (tr.start_time.clone(), tr.end_time.clone()))
                    .collect(),
                enable: ex.enable,
                desc: ex.desc,
            })
            .unwrap_or_default();
        let retriever = Retriever::SlowQuery(Box::new(SlowQueryRetriever::new(
            Arc::clone(&v.table),
            v.columns.clone(),
            extract_input,
            session_input,
        )));
        let vars = sctx.get_session_vars();
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if v.db_name.l == tidb_infoschema::metadef::MetricSchemaName.l {
        let extractor = v
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<MetricTableExtractor>())
            .cloned()
            .unwrap_or_default();
        let vars = sctx.get_session_vars();
        let retriever = Retriever::Metric(Box::new(MetricRetriever::new(
            Arc::clone(&v.table),
            extractor,
            vars.fields.metric_schema_range_duration,
            vars.fields.metric_schema_step,
        )));
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if v.db_name.l == tidb_infoschema::metadef::InformationSchemaName.l
        && matches!(
            v.table.name.o.as_str(),
            TableMetricSummary | TableMetricSummaryByLabel
        )
    {
        let plan_ctx = sctx.get_plan_ctx();
        let restricted_sql = sctx.get_restricted_sql_executor();
        let vars = sctx.get_session_vars();
        let has_process_priv = tidb_planner::core::logical_plan_builder::has_priv(
            plan_ctx.privilege_manager.as_deref(),
            &vars.active_roles,
            mysql::ProcessPriv,
        );
        let extractor = v
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<MetricSummaryTableExtractor>())
            .cloned()
            .unwrap_or_default();
        let retriever = if v.table.name.o.as_str() == TableMetricSummary {
            Retriever::MetricsSummary(Box::new(MetricsSummaryRetriever::new(
                extractor,
                v.query_time_range.clone(),
                has_process_priv,
                restricted_sql,
            )))
        } else {
            Retriever::MetricsSummaryByLabel(Box::new(MetricsSummaryByLabelRetriever::new(
                extractor,
                v.query_time_range.clone(),
                has_process_priv,
                restricted_sql,
            )))
        };
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if v.db_name.l == tidb_infoschema::metadef::InformationSchemaName.l
        && v.table.name.l == TableInspectionRules.to_ascii_lowercase()
    {
        let extractor = v
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<InspectionRuleTableExtractor>())
            .cloned()
            .unwrap_or_default();
        let vars = sctx.get_session_vars();
        let retriever =
            Retriever::InspectionRule(Box::new(InspectionRuleRetriever::new(extractor)));
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if v.db_name.l == tidb_infoschema::metadef::InformationSchemaName.l
        && v.table.name.l == TableInspectionSummary.to_ascii_lowercase()
    {
        let restricted_sql = sctx.get_restricted_sql_executor();
        let extractor = v
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<InspectionSummaryTableExtractor>())
            .cloned()
            .unwrap_or_default();
        let vars = sctx.get_session_vars();
        let retriever = Retriever::InspectionSummary(Box::new(InspectionSummaryRetriever::new(
            extractor,
            v.query_time_range.clone(),
            restricted_sql,
        )));
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if v.db_name.l == tidb_infoschema::metadef::InformationSchemaName.l
        && v.table.name.l == TableInspectionResult.to_ascii_lowercase()
    {
        let restricted_sql = sctx.get_restricted_sql_executor();
        let extractor = v
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<InspectionResultTableExtractor>())
            .cloned()
            .unwrap_or_default();
        let vars = sctx.get_session_vars();
        let retriever = Retriever::InspectionResult(Box::new(InspectionResultRetriever::new(
            extractor,
            v.query_time_range.clone(),
            restricted_sql,
        )));
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if v.db_name.l == tidb_infoschema::metadef::PerformanceSchemaName.l {
        let precomputed_session_vars =
            if v.table.name.l == tidb_infoschema::perfschema::tables::tableNameSessionVariables {
                let sees_restricted = crate::glue::sees_restricted_sys_vars(sctx);
                Some(get_data_from_session_variables(
                    sctx.get_session_vars_mut(),
                    sees_restricted,
                )?)
            } else {
                None
            };
        let store = sctx.get_store();
        let session_manager = sctx.session_manager();
        let local_cpu_profiler = sctx.local_cpu_profiler();
        let local_heap_profiler = sctx.local_heap_profiler();
        let vars = sctx.get_session_vars();
        let retriever = Retriever::PerfSchema(Box::new(
            crate::perfschema_reader::PerfSchemaRetriever::new(
                Arc::clone(&v.table),
                v.columns.clone(),
                store,
                session_manager,
                vars.user.clone(),
                precomputed_session_vars,
                local_cpu_profiler,
                local_heap_profiler,
            ),
        ));
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            retriever,
        )));
    }

    if v.db_name.l == tidb_infoschema::metadef::InformationSchemaName.l
        && v.table.name.o.eq_ignore_ascii_case(TableTiDBIndexUsage)
    {
        return Err(tidb_base::blocked::blocked(
            "X",
            "information_schema.tidb_index_usage (pkg/statistics/handle/usage/indexusage is permanently X)",
        ));
    }

    if v.db_name.l == tidb_infoschema::metadef::InformationSchemaName.l
        && is_empty_information_schema_table(&v.table.name.o)
    {
        let vars = sctx.get_session_vars();
        return Ok(Box::new(MemTableReaderExec::new(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Arc::clone(&v.table),
            Retriever::Dummy(DummyRetriever),
        )));
    }

    Err(tidb_base::errors::new(format!(
        "unknown memory table {}.{}",
        v.db_name.o, v.table.name.o
    )))
}

#[async_trait]
impl Executor for MemTableReaderExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.MemTableReaderExec"
    }

    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    /// Open implements the Executor Open interface. Lazy transaction activation runs in
    /// [`build_mem_table`] because `open` does not hold the session (N2).
    // go: MemTableReaderExec.Open L2 (lazy txn activation runs in build_mem_table, N2)
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        Ok(())
    }

    /// Next implements the Executor Next interface (`pkg/executor/memtable_reader.go:113-154`).
    // go: MemTableReaderExec.Next L2 (InspectionTableCache captured from SessionVars in build_mem_table, N2)
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        // The `InspectionTableCache` is assigned at the start of `INSPECTION_RESULT` retrieval
        // and cleared at the end, so `None` represents non-inspection mode.
        let rows = if let Some(cache) = self.inspection_table_cache.as_ref().map(Arc::clone)
            && self.is_inspection_cacheable_table(&self.table.name.l)
        {
            if !self.cache_retrieved {
                let tbl = self.table.name.l.clone();
                let cached = cache.lock().get(&tbl).cloned();
                let snapshot = match cached {
                    Some(snap) => snap,
                    None => {
                        let snap = match self.retrieve_rows(ctx).await {
                            Ok(rows) => InspectionTableSnapshot { rows, err: None },
                            Err(err) => InspectionTableSnapshot {
                                rows: Vec::new(),
                                err: Some(err),
                            },
                        };
                        cache.lock().insert(tbl, snap.clone());
                        snap
                    }
                };
                self.cache_retrieved = true;
                if let Some(err) = snapshot.err {
                    return Err(err);
                }
                snapshot.rows
            } else {
                Vec::new()
            }
        } else {
            self.retrieve_rows(ctx).await?
        };
        if rows.is_empty() {
            req.reset();
            return Ok(());
        }

        req.grow_and_reset(rows.len());
        let types: Vec<_> = exec::ret_types(self)
            .iter()
            .map(|t| t.as_ref().clone())
            .collect();
        let mut mutable_row = mut_row_from_types(&types);
        for row in &rows {
            mutable_row.set_datums(row);
            req.append_row(mutable_row.to_row());
        }
        Ok(())
    }

    /// Close implements the Executor Close interface (`pkg/executor/memtable_reader.go:157-162`).
    // go: MemTableReaderExec.Close L2 (registers retriever runtime stats via BaseExecutorV2 stmt_ctx after closing retriever so worker stats are final, N2)
    async fn close(&mut self) -> Result<(), Error> {
        let res = self.retriever.close().await;
        let stats = self.retriever.get_runtime_stats();
        if let Some(stats) = stats
            && self.runtime_stats().is_some()
            && let Some(coll) = self
                .base
                .stats
                .stmt_ctx()
                .and_then(|sc| sc.runtime_stats_coll.as_ref())
        {
            coll.register_stats(self.base.meta.id() as i64, stats);
        }
        res
    }
}

/// `clusterConfigRetriever` reads `INFORMATION_SCHEMA.CLUSTER_CONFIG`
/// (`pkg/executor/memtable_reader.go:164-313`).
pub(crate) struct ClusterConfigRetriever {
    retrieved: bool,
    extractor: ClusterTableExtractor,
    has_config_priv: bool,
    cluster_topo: ClusterTopologyInput,
    store: Option<Arc<dyn tidb_kv::kv::Storage>>,
}

impl ClusterConfigRetriever {
    // glue: constructor capturing session privs, etcd topology, and storage in build_mem_table (N2)
    pub(crate) fn new(
        extractor: ClusterTableExtractor,
        has_config_priv: bool,
        cluster_topo: ClusterTopologyInput,
        store: Option<Arc<dyn tidb_kv::kv::Storage>>,
    ) -> Self {
        Self {
            retrieved: false,
            extractor,
            has_config_priv,
            cluster_topo,
            store,
        }
    }

    /// `clusterConfigRetriever.retrieve` (`pkg/executor/memtable_reader.go:171-177`).
    /// Note Go checks `SkipRequest` BEFORE `ConfigPriv` (`1227`).
    // go: clusterConfigRetriever.retrieve L2 (privs/topology/storage captured in build_mem_table, N2)
    pub(crate) async fn retrieve(
        &mut self,
        stmt_ctx: Option<&StatementContext>,
    ) -> Result<Vec<Vec<Datum>>, Error> {
        if self.extractor.skip_request || self.retrieved {
            return Ok(Vec::new());
        }
        self.retrieved = true;
        fetch_cluster_config(
            self.has_config_priv,
            &self.cluster_topo,
            self.store.as_deref(),
            &self.extractor.node_types,
            &self.extractor.instances,
            stmt_ctx,
        )
        .await
    }
}

/// `fetchClusterConfig` (`pkg/executor/memtable_reader.go:179-313`).
// go: fetchClusterConfig L2 (uses Storage::diag_storage::http_get_node + pre-fetched etcd topology, N2; failpoint mockClusterConfigServerInfo omitted)
pub(crate) async fn fetch_cluster_config(
    has_config_priv: bool,
    cluster_topo: &ClusterTopologyInput,
    store: Option<&dyn tidb_kv::kv::Storage>,
    node_types: &BTreeSet<String>,
    node_addrs: &BTreeSet<String>,
    stmt_ctx: Option<&StatementContext>,
) -> Result<Vec<Vec<Datum>>, Error> {
    if !has_config_priv {
        return Err(ErrSpecificAccessDenied.gen_with_stack_by_args(go_args!["CONFIG"]));
    }
    let servers_info = get_cluster_server_info(cluster_topo, store, stmt_ctx).await?;
    let servers_info = filter_cluster_server_info(servers_info, node_types, node_addrs);
    let diag = store
        .and_then(|s| s.diag_storage())
        .ok_or_else(|| tidb_base::errors::new("storage does not expose diagnostic HTTP client"))?;

    let mut futures = Vec::with_capacity(servers_info.len());
    for (idx, srv) in servers_info.into_iter().enumerate() {
        if srv.status_addr.is_empty() {
            if let Some(sc) = stmt_ctx {
                sc.append_warning(tidb_base::errors::new_no_stack_error(format!(
                    "{} node {} does not contain status address",
                    srv.server_type, srv.address
                )));
            }
            continue;
        }
        futures.push(async move {
            let path = match srv.server_type.as_str() {
                "pd" => "/pd/api/v1/config",
                "tikv" | "tidb" | "tiflash" | "ticdc" => "/config",
                "tiproxy" => "/api/admin/config?format=json",
                "tso" => "/tso/api/v1/config",
                "scheduling" => "/scheduling/api/v1/config",
                other => {
                    return (
                        idx,
                        Err(tidb_base::errors::new(format!(
                            "currently we do not support get config from node type: {other}({})",
                            srv.address
                        ))),
                    );
                }
            };
            let headers = [("PD-Allow-follower-handle", "true")];
            let resp = match diag
                .http_get_node(
                    &srv.status_addr,
                    path,
                    &headers,
                    None,
                    INTERNAL_HTTP_TIMEOUT,
                )
                .await
            {
                Ok(r) => r,
                Err(err) => return (idx, Err(err)),
            };
            if resp.status != 200 {
                return (
                    idx,
                    Err(tidb_base::errors::new(format!(
                        "request http://{}{path} failed: status {}",
                        srv.status_addr, resp.status
                    ))),
                );
            }
            let raw_val = match gojson::unmarshal(&resp.body) {
                Ok(v) => v,
                Err(msg) => return (idx, Err(tidb_base::errors::new(msg))),
            };
            let GoJsonValue::Object(ref nested) = raw_val else {
                return (
                    idx,
                    Err(tidb_base::errors::new(
                        "config response is not a JSON object",
                    )),
                );
            };
            let data = tidb_base::config::flatten_config_items(nested);
            let mut rows = Vec::with_capacity(data.len());
            for (key, val) in &data {
                if tidb_base::config::contain_hidden_config(key) {
                    continue;
                }
                let val_str = match val {
                    GoJsonValue::String(s) => s.clone(),
                    other => gojson::marshal(other),
                };
                rows.push(vec![
                    new_string_datum(srv.server_type.as_str()),
                    new_string_datum(srv.address.as_str()),
                    new_string_datum(key.as_str()),
                    new_string_datum(val_str),
                ]);
            }
            (idx, Ok(rows))
        });
    }

    let mut results = futures::future::join_all(futures).await;
    results.sort_by_key(|(idx, _)| *idx);

    let mut final_rows = Vec::new();
    for (_, res) in results {
        match res {
            Ok(rows) => final_rows.extend(rows),
            Err(err) => {
                if let Some(sc) = stmt_ctx {
                    sc.append_warning(err);
                }
            }
        }
    }
    Ok(final_rows)
}

/// `diagnosticspb.ServerInfoType` discriminants (`client-rust/src/generated/diagnosticspb.rs`).
const SERVER_INFO_TYPE_HARDWARE: i32 = 1;
const SERVER_INFO_TYPE_SYSTEM: i32 = 2;
const SERVER_INFO_TYPE_LOAD: i32 = 3;

// glue: maps CLUSTER_{HARDWARE,SYSTEMINFO,LOAD} to diagnosticspb.ServerInfoType and required privilege
fn cluster_server_info_type_and_priv(table_name: &str) -> (i32, tidb_base::mysql::PrivilegeType) {
    match table_name {
        TableClusterHardware => (SERVER_INFO_TYPE_HARDWARE, tidb_base::mysql::ConfigPriv),
        TableClusterSystemInfo => (SERVER_INFO_TYPE_SYSTEM, tidb_base::mysql::ProcessPriv),
        _ => (SERVER_INFO_TYPE_LOAD, tidb_base::mysql::ProcessPriv),
    }
}

/// `clusterLogBatchSize` (`pkg/executor/memtable_reader.go:58`).
const CLUSTER_LOG_BATCH_SIZE: usize = 256;

/// `clusterServerInfoRetriever` (`pkg/executor/memtable_reader.go:315-345`).
pub(crate) struct ClusterServerInfoRetriever {
    table: Arc<TableInfo>,
    columns: Vec<Arc<ColumnInfo>>,
    extractor: ClusterTableExtractor,
    server_info_type: i32,
    has_req_priv: bool,
    cluster_topo: ClusterTopologyInput,
    store: Option<Arc<dyn tidb_kv::kv::Storage>>,
    retrieved: bool,
}

impl ClusterServerInfoRetriever {
    // glue: constructor capturing session state in build_mem_table (N2)
    pub(crate) fn new(
        table: Arc<TableInfo>,
        columns: Vec<Arc<ColumnInfo>>,
        extractor: ClusterTableExtractor,
        server_info_type: i32,
        has_req_priv: bool,
        cluster_topo: ClusterTopologyInput,
        store: Option<Arc<dyn tidb_kv::kv::Storage>>,
    ) -> Self {
        Self {
            table,
            columns,
            extractor,
            server_info_type,
            has_req_priv,
            cluster_topo,
            store,
            retrieved: false,
        }
    }

    /// `clusterServerInfoRetriever.retrieve` (`pkg/executor/memtable_reader.go:323-345`).
    // go: clusterServerInfoRetriever.retrieve L2 (enforces PROCESS/CONFIG before SkipRequest matching Go; fetches via DiagStorage::fetch_server_info, N2)
    pub(crate) async fn retrieve(
        &mut self,
        stmt_ctx: Option<&StatementContext>,
    ) -> Result<Vec<Vec<Datum>>, Error> {
        match self.server_info_type {
            SERVER_INFO_TYPE_LOAD | SERVER_INFO_TYPE_SYSTEM if !self.has_req_priv => {
                return Err(ErrSpecificAccessDenied.gen_with_stack_by_args(go_args!("PROCESS")));
            }
            SERVER_INFO_TYPE_HARDWARE if !self.has_req_priv => {
                return Err(ErrSpecificAccessDenied.gen_with_stack_by_args(go_args!("CONFIG")));
            }
            _ => {}
        }
        if self.extractor.skip_request || self.retrieved {
            return Ok(Vec::new());
        }
        self.retrieved = true;
        let servers_info =
            get_cluster_server_info(&self.cluster_topo, self.store.as_deref(), stmt_ctx).await?;
        let filtered = filter_cluster_server_info(
            servers_info,
            &self.extractor.node_types,
            &self.extractor.instances,
        );
        let rows = fetch_cluster_server_info_without_privilege_check(
            self.store.as_ref(),
            &filtered,
            self.server_info_type,
            stmt_ctx,
        )
        .await?;
        Ok(adjust_columns(&rows, &self.columns, &self.table))
    }
}

/// `parseFailpointServerInfo` (`pkg/executor/memtable_reader.go:347-359`).
// go: parseFailpointServerInfo L1
#[allow(dead_code)]
fn parse_failpoint_server_info(s: &str) -> Vec<ClusterServerInfo> {
    let servers: Vec<&str> = s.split(';').collect();
    let mut servers_info = Vec::with_capacity(servers.len());
    for server in servers {
        let parts: Vec<&str> = server.split(',').collect();
        servers_info.push(ClusterServerInfo {
            status_addr: parts[2].to_owned(),
            address: parts[1].to_owned(),
            server_type: parts[0].to_owned(),
            ..ClusterServerInfo::default()
        });
    }
    servers_info
}

const normalPeer: &str = "NORMAL";
const pendingPeer: &str = "PENDING";
const downPeer: &str = "DOWN";

/// `tikvRegionPeersRetriever` reads `INFORMATION_SCHEMA.TIKV_REGION_PEERS`
/// (`pkg/executor/memtable_reader.go:891-1025`).
pub(crate) struct TikvRegionPeersRetriever {
    extractor: TikvRegionPeersExtractor,
    store: Option<Arc<dyn tidb_kv::kv::Storage>>,
    retrieved: bool,
}

impl TikvRegionPeersRetriever {
    // glue: constructor capturing session storage in build_mem_table (N2)
    pub(crate) fn new(
        extractor: TikvRegionPeersExtractor,
        store: Option<Arc<dyn tidb_kv::kv::Storage>>,
    ) -> Self {
        Self {
            extractor,
            store,
            retrieved: false,
        }
    }

    /// `tikvRegionPeersRetriever.retrieve` (`pkg/executor/memtable_reader.go:897-966`).
    // go: tikvRegionPeersRetriever.retrieve L2 (session storage captured in build_mem_table, N2)
    pub(crate) async fn retrieve(&mut self) -> Result<Vec<Vec<Datum>>, Error> {
        if self.extractor.skip_request || self.retrieved {
            return Ok(Vec::new());
        }
        self.retrieved = true;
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
        let tikv_helper = Helper::from_storage(store);
        let pd_cli = tikv_helper.try_get_pd_http_client()?;

        let mut regions_info: Vec<PdRegionInfo> = Vec::new();
        let mut regions_info_by_store_id: Vec<PdRegionInfo> = Vec::new();
        let mut region_map: HashMap<i64, PdRegionInfo> = HashMap::new();
        let mut store_map: HashSet<i64> = HashSet::new();

        if self.extractor.store_ids.is_empty() && self.extractor.region_ids.is_empty() {
            let all_regions = pd_cli.get_regions().await?;
            return self.pack_tikv_region_peers_rows(&all_regions.regions, &store_map);
        }

        for &store_id in &self.extractor.store_ids {
            // if a region_id located in 1, 4, 7 store we will get all of them when request any store_id,
            // storeMap is used to filter peers on unexpected stores.
            store_map.insert(store_id as i64);
            let store_regions_info = pd_cli.get_regions_by_store_id(store_id).await?;
            for region_info in store_regions_info.regions {
                // regionMap is used to remove dup regions and record the region in regionsInfoByStoreID.
                if let std::collections::hash_map::Entry::Vacant(e) =
                    region_map.entry(region_info.id)
                {
                    e.insert(region_info.clone());
                    regions_info_by_store_id.push(region_info);
                }
            }
        }

        if self.extractor.region_ids.is_empty() {
            return self.pack_tikv_region_peers_rows(&regions_info_by_store_id, &store_map);
        }

        for &region_id in &self.extractor.region_ids {
            if let Some(region_info_by_store_id) = region_map.get(&(region_id as i64)) {
                regions_info.push(region_info_by_store_id.clone());
            } else if self.extractor.store_ids.is_empty() {
                // if there is storeIDs, target region_id is fetched by storeIDs,
                // otherwise we need to fetch it from PD.
                let region_info = pd_cli.get_region_by_id(region_id).await?;
                regions_info.push(region_info);
            }
        }

        self.pack_tikv_region_peers_rows(&regions_info, &store_map)
    }

    /// `tikvRegionPeersRetriever.isUnexpectedStoreID` (`pkg/executor/memtable_reader.go:968-976`).
    // go: tikvRegionPeersRetriever.isUnexpectedStoreID L1
    fn is_unexpected_store_id(&self, store_id: i64, store_map: &HashSet<i64>) -> bool {
        if self.extractor.store_ids.is_empty() {
            return false;
        }
        !store_map.contains(&store_id)
    }

    /// `tikvRegionPeersRetriever.packTiKVRegionPeersRows` (`pkg/executor/memtable_reader.go:978-1025`).
    // go: tikvRegionPeersRetriever.packTiKVRegionPeersRows L1
    fn pack_tikv_region_peers_rows(
        &self,
        regions_info: &[PdRegionInfo],
        store_map: &HashSet<i64>,
    ) -> Result<Vec<Vec<Datum>>, Error> {
        let mut rows = Vec::new();
        for region in regions_info {
            let mut records = Vec::with_capacity(region.peers.len());
            let mut pending_peer_id_set = HashSet::with_capacity(region.pending_peers.len());
            for peer in &region.pending_peers {
                pending_peer_id_set.insert(peer.id);
            }
            let mut down_peer_map = HashMap::with_capacity(region.down_peers.len());
            for peer_stat in &region.down_peers {
                down_peer_map.insert(peer_stat.peer.id, peer_stat.down_seconds);
            }
            for peer in &region.peers {
                // isUnexpectedStoreID returns true if we should filter this peer.
                if self.is_unexpected_store_id(peer.store_id, store_map) {
                    continue;
                }
                let mut row = vec![Datum::default(); 7];
                row[0] = new_int_datum(region.id);
                row[1] = new_int_datum(peer.id);
                row[2] = new_int_datum(peer.store_id);
                row[3] = new_int_datum(i64::from(peer.is_learner));
                row[4] = new_int_datum(i64::from(peer.id == region.leader.id));
                if let Some(&down_sec) = down_peer_map.get(&peer.id) {
                    row[5] = new_string_datum(downPeer);
                    row[6] = new_int_datum(down_sec);
                } else if pending_peer_id_set.contains(&peer.id) {
                    row[5] = new_string_datum(pendingPeer);
                } else {
                    row[5] = new_string_datum(normalPeer);
                }
                records.push(row);
            }
            rows.extend(records);
        }
        Ok(rows)
    }
}

const HOT_REGIONS_HISTORY_BATCH_SIZE: usize = 256;

/// `hotRegionsResult` (`pkg/executor/memtable_reader.go:612-616`).
#[derive(Debug)]
struct HotRegionsResult {
    _addr: String,
    messages: Option<HistoryHotRegions>,
    err: Option<Error>,
}

/// `hotRegionsResponseHeap` (`pkg/executor/memtable_reader.go:618-646`).
#[derive(Debug, Default)]
struct HotRegionsResponseHeap(Vec<HotRegionsResult>);

impl HotRegionsResponseHeap {
    /// `hotRegionsResponseHeap.Len` (`pkg/executor/memtable_reader.go:620-622`).
    // go: hotRegionsResponseHeap.Len L1
    fn len(&self) -> usize {
        self.0.len()
    }

    /// `hotRegionsResponseHeap.Less` (`pkg/executor/memtable_reader.go:624-630`).
    // go: hotRegionsResponseHeap.Less L1
    fn less(&self, i: usize, j: usize) -> bool {
        let lhs = &self.0[i].messages.as_ref().unwrap().history_hot_region[0];
        let rhs = &self.0[j].messages.as_ref().unwrap().history_hot_region[0];
        if lhs.update_time != rhs.update_time {
            return lhs.update_time < rhs.update_time;
        }
        lhs.hot_degree < rhs.hot_degree
    }

    /// `hotRegionsResponseHeap.Swap` (`pkg/executor/memtable_reader.go:632-634`).
    // go: hotRegionsResponseHeap.Swap L1
    fn swap(&mut self, i: usize, j: usize) {
        self.0.swap(i, j);
    }

    /// `hotRegionsResponseHeap.Push` (`pkg/executor/memtable_reader.go:636-638`).
    // go: hotRegionsResponseHeap.Push L1
    fn push(&mut self, x: HotRegionsResult) {
        self.0.push(x);
    }

    /// `hotRegionsResponseHeap.Pop` (`pkg/executor/memtable_reader.go:640-646`).
    // go: hotRegionsResponseHeap.Pop L1
    fn pop(&mut self) -> Option<HotRegionsResult> {
        self.0.pop()
    }

    // glue: Go container/heap.Init over Len/Less/Swap
    fn heap_init(&mut self) {
        let n = self.len();
        for i in (0..n / 2).rev() {
            self.sift_down(i, n);
        }
    }

    // glue: Go container/heap.Push over Push/Less/Swap
    fn heap_push(&mut self, x: HotRegionsResult) {
        self.push(x);
        let idx = self.len() - 1;
        self.sift_up(idx);
    }

    // glue: Go container/heap.Pop over Pop/Less/Swap
    fn heap_pop(&mut self) -> Option<HotRegionsResult> {
        let n = self.len();
        if n == 0 {
            return None;
        }
        let last = n - 1;
        self.swap(0, last);
        self.sift_down(0, last);
        self.pop()
    }

    // glue: container/heap.up
    fn sift_up(&mut self, mut j: usize) {
        while j > 0 {
            let i = (j - 1) / 2;
            if !self.less(j, i) {
                break;
            }
            self.swap(i, j);
            j = i;
        }
    }

    // glue: container/heap.down
    fn sift_down(&mut self, i0: usize, n: usize) {
        let mut i = i0;
        loop {
            let j1 = 2 * i + 1;
            if j1 >= n {
                break;
            }
            let mut j = j1;
            let j2 = j1 + 1;
            if j2 < n && self.less(j2, j1) {
                j = j2;
            }
            if !self.less(j, i) {
                break;
            }
            self.swap(i, j);
            i = j;
        }
    }
}

/// `hotRegionsHistoryRetriver` (`pkg/executor/memtable_reader.go:648-889`).
pub(crate) struct HotRegionsHistoryRetriever {
    table: Arc<TableInfo>,
    columns: Vec<Arc<ColumnInfo>>,
    is_drained: bool,
    retrieving: bool,
    heap: HotRegionsResponseHeap,
    extractor: HotRegionsHistoryTableExtractor,
    is: InfoSchemaRef,
    store: Option<Arc<dyn tidb_kv::kv::Storage>>,
    has_process_priv: bool,
    time_zone: Arc<Location>,
}

impl HotRegionsHistoryRetriever {
    // glue: constructor capturing session state in build_mem_table (N2)
    pub(crate) fn new(
        table: Arc<TableInfo>,
        columns: Vec<Arc<ColumnInfo>>,
        extractor: HotRegionsHistoryTableExtractor,
        is: InfoSchemaRef,
        store: Option<Arc<dyn tidb_kv::kv::Storage>>,
        has_process_priv: bool,
        time_zone: Arc<Location>,
    ) -> Self {
        Self {
            table,
            columns,
            is_drained: false,
            retrieving: false,
            heap: HotRegionsResponseHeap::default(),
            extractor,
            is,
            store,
            has_process_priv,
            time_zone,
        }
    }

    /// `hotRegionsHistoryRetriver.initialize` (`pkg/executor/memtable_reader.go:692-720`).
    // go: hotRegionsHistoryRetriver.initialize L2 (uses DiagStorage::get_members/pd_http_urls and async join_all instead of Go channels, N2)
    async fn initialize(&self) -> Result<Vec<HotRegionsResult>, Error> {
        if !self.has_process_priv {
            return Err(ErrSpecificAccessDenied.gen_with_stack_by_args(go_args!("PROCESS")));
        }
        let Some(diag) = self.store.as_ref().and_then(|s| s.diag_storage()) else {
            return Err(tidb_base::errors::new(
                "Information about hot region can be gotten only when the storage is TiKV",
            ));
        };
        let pd_addrs = collect_pd_status_addrs(diag).await?;
        if self.extractor.start_time == 0 {
            return Err(tidb_base::errors::new(
                "denied to scan hot regions, please specified the start time, such as `update_time > '2020-01-01 00:00:00'`",
            ));
        }
        if self.extractor.end_time == 0 {
            return Err(tidb_base::errors::new(
                "denied to scan hot regions, please specified the end time, such as `update_time < '2020-01-01 00:00:00'`",
            ));
        }
        let req = HistoryHotRegionsRequest {
            start_time: self.extractor.start_time,
            end_time: self.extractor.end_time,
            region_ids: self.extractor.region_ids.clone(),
            store_ids: self.extractor.store_ids.clone(),
            peer_ids: self.extractor.peer_ids.clone(),
            is_learners: self.extractor.is_learners.clone(),
            is_leaders: self.extractor.is_leaders.clone(),
            hot_region_type: Vec::new(),
        };
        self.start_retrieving(diag, &pd_addrs, &req).await
    }

    /// `hotRegionsHistoryRetriver.startRetrieving` (`pkg/executor/memtable_reader.go:722-770`).
    // go: hotRegionsHistoryRetriver.startRetrieving L2 (concurrent per-PD HTTP fan-out via futures::future::join_all)
    async fn start_retrieving(
        &self,
        diag: &dyn tidb_kv::diag::DiagStorage,
        pd_addrs: &[String],
        base_req: &HistoryHotRegionsRequest,
    ) -> Result<Vec<HotRegionsResult>, Error> {
        let mut futs = Vec::new();
        for addr in pd_addrs {
            for typ in &self.extractor.hot_region_types {
                let mut req = base_req.clone();
                req.hot_region_type = vec![typ.clone()];
                let addr_owned = addr.clone();
                futs.push(async move {
                    match fetch_history_hot_regions_from_node(diag, &addr_owned, &req).await {
                        Ok(messages) => HotRegionsResult {
                            _addr: addr_owned,
                            messages: Some(messages),
                            err: None,
                        },
                        Err(err) => HotRegionsResult {
                            _addr: addr_owned,
                            messages: None,
                            err: Some(err),
                        },
                    }
                });
            }
        }
        Ok(futures::future::join_all(futs).await)
    }

    /// `hotRegionsHistoryRetriver.retrieve` (`pkg/executor/memtable_reader.go:772-829`).
    // go: hotRegionsHistoryRetriver.retrieve L2 (adjusts output columns to PhysicalMemTable projection, N2)
    pub(crate) async fn retrieve(&mut self, ctx: &ExecCtx) -> Result<Vec<Vec<Datum>>, Error> {
        if self.extractor.skip_request || self.is_drained {
            return Ok(Vec::new());
        }
        if !self.retrieving {
            self.retrieving = true;
            let results = match self.initialize().await {
                Ok(res) => res,
                Err(err) => {
                    self.is_drained = true;
                    return Err(err);
                }
            };
            self.heap = HotRegionsResponseHeap::default();
            for res in results {
                if let Some(err) = res.err {
                    ctx.stmt.append_warning(err);
                    continue;
                }
                if res
                    .messages
                    .as_ref()
                    .is_none_or(|m| m.history_hot_region.is_empty())
                {
                    continue;
                }
                self.heap.push(res);
            }
            self.heap.heap_init();
        }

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
        let tikv_helper = Helper::from_storage(store);
        let tables = tikv_helper
            .get_tables_info_with_key_range(&self.is, Some(&|dbs| tikv_helper.filter_mem_dbs(dbs)))
            .await;

        let mut final_rows = Vec::new();
        while self.heap.len() > 0 && final_rows.len() < HOT_REGIONS_HISTORY_BATCH_SIZE {
            let mut min_item = self.heap.heap_pop().unwrap();
            let first = min_item
                .messages
                .as_mut()
                .unwrap()
                .history_hot_region
                .remove(0);
            let rows = self.get_hot_region_row_with_schema_info(
                &first,
                &tikv_helper,
                &tables,
                &self.time_zone,
            );
            final_rows.extend(rows);
            if !min_item
                .messages
                .as_ref()
                .unwrap()
                .history_hot_region
                .is_empty()
            {
                self.heap.heap_push(min_item);
            }
        }
        self.is_drained = self.heap.len() == 0;
        Ok(adjust_columns(&final_rows, &self.columns, &self.table))
    }

    /// `hotRegionsHistoryRetriver.getHotRegionRowWithSchemaInfo` (`pkg/executor/memtable_reader.go:831-889`).
    // go: hotRegionsHistoryRetriver.getHotRegionRowWithSchemaInfo L1
    fn get_hot_region_row_with_schema_info(
        &self,
        his_hot_region: &HistoryHotRegion,
        tikv_helper: &Helper,
        tables: &[TableInfoWithKeyRange],
        _tz: &Arc<Location>,
    ) -> Vec<Vec<Datum>> {
        let region_info = PdRegionInfo {
            id: his_hot_region.region_id as i64,
            start_key: his_hot_region.start_key.clone(),
            end_key: his_hot_region.end_key.clone(),
            ..PdRegionInfo::default()
        };
        let mut regions = vec![&region_info];
        let regions_table_infos: HashMap<i64, Vec<RegionTableInfo>> =
            tikv_helper.parse_regions_table_infos(&mut regions, tables);

        let mut rows = Vec::new();
        if let Some(table_infos) = regions_table_infos.get(&(his_hot_region.region_id as i64)) {
            for table_info in table_infos {
                let ms = his_hot_region.update_time;
                // Match Go memtable_reader.go:849-853: `time.UnixMilli` returns `time.Local` and
                // `updateTimestamp.In(tz)` discards its return value, so `FromGoTime` takes the
                // host-local wall clock regardless of the session `_tz`.
                let update_ts = gotime::unix(
                    ms.div_euclid(1000),
                    ms.rem_euclid(1000) * gotime::MILLISECOND,
                )
                .in_loc(&gotime::local());
                let update_time = new_time(from_go_time(&update_ts), mysql::TypeTimestamp, 0);
                let (index_name_d, index_id_d) = if table_info.is_index
                    && let Some(idx) = &table_info.index
                {
                    (
                        new_string_datum(idx.name.o.to_uppercase()),
                        new_int_datum(idx.id),
                    )
                } else {
                    (Datum::default(), Datum::default())
                };
                rows.push(vec![
                    new_time_datum(update_time),
                    new_string_datum(table_info.db.name.o.to_uppercase()),
                    new_string_datum(table_info.table.name.o.to_uppercase()),
                    new_int_datum(table_info.table.id),
                    index_name_d,
                    index_id_d,
                    new_int_datum(his_hot_region.region_id as i64),
                    new_int_datum(his_hot_region.store_id as i64),
                    new_int_datum(his_hot_region.peer_id as i64),
                    new_int_datum(i64::from(his_hot_region.is_learner)),
                    new_int_datum(i64::from(his_hot_region.is_leader)),
                    new_string_datum(his_hot_region.hot_region_type.to_uppercase()),
                    new_int_datum(his_hot_region.hot_degree),
                    new_float64_datum(his_hot_region.flow_bytes),
                    new_float64_datum(his_hot_region.key_rate),
                    new_float64_datum(his_hot_region.query_rate),
                ]);
            }
        }
        rows
    }
}

// glue: resolve per-PD host:port addresses from DiagStorage::get_members / pd_http_urls
async fn collect_pd_status_addrs(
    diag: &dyn tidb_kv::diag::DiagStorage,
) -> Result<Vec<String>, Error> {
    let strip_scheme = |u: &str| -> String {
        u.trim_start_matches("https://")
            .trim_start_matches("http://")
            .trim_end_matches('/')
            .to_owned()
    };
    let mut addrs = Vec::new();
    let mut seen = HashSet::new();
    if let Ok(members) = diag.get_members().await {
        for m in members.members {
            if let Some(u) = m.client_urls.first() {
                let host = strip_scheme(u);
                if !host.is_empty() && seen.insert(host.clone()) {
                    addrs.push(host);
                }
            }
        }
    }
    if addrs.is_empty() {
        for u in diag.pd_http_urls().await.unwrap_or_default() {
            let host = strip_scheme(&u);
            if !host.is_empty() && seen.insert(host.clone()) {
                addrs.push(host);
            }
        }
    }
    Ok(addrs)
}

/// Converts diagnostic `ServerInfoItem` entries into 6-column cluster rows
/// (`pkg/infoschema/tables.go:2681-2697`).
// go: pkg/infoschema/tables.go serverInfoItemToRows L1
fn server_info_item_to_rows(
    items: Vec<DiagServerInfoItem>,
    tp: &str,
    addr: &str,
) -> Vec<Vec<Datum>> {
    let mut rows = Vec::with_capacity(items.len());
    for item in items {
        for (k, v) in item.pairs {
            rows.push(vec![
                new_string_datum(tp),
                new_string_datum(addr),
                new_string_datum(item.tp.as_str()),
                new_string_datum(item.name.as_str()),
                new_string_datum(k),
                new_string_datum(v),
            ]);
        }
    }
    rows
}

/// Fetches diagnostic server info from one remote node via `DiagStorage::fetch_server_info`
/// (`pkg/infoschema/tables.go:2699-2729`).
// go: pkg/infoschema/tables.go getServerInfoByGRPC L2 (delegates gRPC dial/TLS/10s timeout to DiagStorage::fetch_server_info)
async fn get_server_info_by_grpc(
    diag: &dyn DiagStorage,
    address: &str,
    tp: i32,
) -> Result<Vec<DiagServerInfoItem>, Error> {
    diag.fetch_server_info(address, tp, Duration::from_secs(10))
        .await
}

/// Fetches hardware/load/system info from each node via `DiagStorage::fetch_server_info`
/// concurrently, preserving input node order and recording per-node failures as warnings
/// (`pkg/infoschema/tables.go:2629-2679`).
// go: pkg/infoschema/tables.go FetchClusterServerInfoWithoutPrivilegeCheck L2 (uses DiagStorage::fetch_server_info + futures::future::join_all)
async fn fetch_cluster_server_info_without_privilege_check(
    store: Option<&Arc<dyn tidb_kv::kv::Storage>>,
    servers_info: &[ClusterServerInfo],
    server_info_type: i32,
    stmt_ctx: Option<&StatementContext>,
) -> Result<Vec<Vec<Datum>>, Error> {
    let Some(diag) = store.and_then(|s| s.diag_storage()) else {
        return Ok(Vec::new());
    };
    let mut futs = Vec::with_capacity(servers_info.len());
    for (idx, srv) in servers_info.iter().enumerate() {
        let remote = if srv.server_type == "tidb" || srv.server_type == "tiproxy" {
            srv.status_addr.clone()
        } else {
            srv.address.clone()
        };
        let server_tp = srv.server_type.clone();
        let addr = srv.address.clone();
        futs.push(async move {
            match get_server_info_by_grpc(diag, &remote, server_info_type).await {
                Ok(items) => {
                    let rows = server_info_item_to_rows(items, &server_tp, &addr);
                    (idx, Ok(rows))
                }
                Err(err) => (idx, Err(err)),
            }
        });
    }
    let mut results = futures::future::join_all(futs).await;
    results.sort_by_key(|(idx, _)| *idx);
    let mut final_rows = Vec::new();
    for (_, res) in results {
        match res {
            Ok(rows) => final_rows.extend(rows),
            Err(err) => {
                if let Some(sc) = stmt_ctx {
                    sc.append_warning(err);
                }
            }
        }
    }
    Ok(final_rows)
}

/// `logStreamResult` (`pkg/executor/memtable_reader.go:369-377`).
struct LogStreamResult {
    stream: Option<DiagLogStream>,
    addr: String,
    typ: String,
    messages: VecDeque<DiagLogMessage>,
    err: Option<Error>,
}

/// `logResponseHeap` (`pkg/executor/memtable_reader.go:379-406`).
#[derive(Default)]
struct LogResponseHeap(Vec<LogStreamResult>);

impl LogResponseHeap {
    /// `logResponseHeap.Len` (`pkg/executor/memtable_reader.go:381-383`).
    // go: logResponseHeap.Len L1
    fn len(&self) -> usize {
        self.0.len()
    }

    /// `logResponseHeap.Less` (`pkg/executor/memtable_reader.go:385-390`).
    // go: logResponseHeap.Less L1
    fn less(&self, i: usize, j: usize) -> bool {
        let lhs = self.0[i].messages[0].time;
        let rhs = self.0[j].messages[0].time;
        if lhs != rhs {
            return lhs < rhs;
        }
        self.0[i].typ < self.0[j].typ
    }

    /// `logResponseHeap.Swap` (`pkg/executor/memtable_reader.go:392-394`).
    // go: logResponseHeap.Swap L1
    fn swap(&mut self, i: usize, j: usize) {
        self.0.swap(i, j);
    }

    /// `logResponseHeap.Push` (`pkg/executor/memtable_reader.go:396-398`).
    // go: logResponseHeap.Push L1
    fn push(&mut self, x: LogStreamResult) {
        self.0.push(x);
    }

    /// `logResponseHeap.Pop` (`pkg/executor/memtable_reader.go:400-406`).
    // go: logResponseHeap.Pop L1
    fn pop(&mut self) -> Option<LogStreamResult> {
        self.0.pop()
    }

    // glue: Go container/heap.Init over Len/Less/Swap
    fn heap_init(&mut self) {
        let n = self.len();
        for i in (0..n / 2).rev() {
            self.sift_down(i, n);
        }
    }

    // glue: Go container/heap.Push over Push/Less/Swap
    fn heap_push(&mut self, x: LogStreamResult) {
        self.push(x);
        let idx = self.len() - 1;
        self.sift_up(idx);
    }

    // glue: Go container/heap.Pop over Pop/Less/Swap
    fn heap_pop(&mut self) -> Option<LogStreamResult> {
        let n = self.len();
        if n == 0 {
            return None;
        }
        let last = n - 1;
        self.swap(0, last);
        self.sift_down(0, last);
        self.pop()
    }

    // glue: container/heap.up
    fn sift_up(&mut self, mut j: usize) {
        while j > 0 {
            let i = (j - 1) / 2;
            if !self.less(j, i) {
                break;
            }
            self.swap(i, j);
            j = i;
        }
    }

    // glue: container/heap.down
    fn sift_down(&mut self, i0: usize, n: usize) {
        let mut i = i0;
        loop {
            let j1 = 2 * i + 1;
            if j1 >= n {
                break;
            }
            let mut j = j1;
            let j2 = j1 + 1;
            if j2 < n && self.less(j2, j1) {
                j = j2;
            }
            if !self.less(j, i) {
                break;
            }
            self.swap(i, j);
            i = j;
        }
    }
}

/// Maps a log level string to `diagnosticspb.LogLevel` (`sysutil.ParseLogLevel`).
// glue: Go sysutil.ParseLogLevel
fn parse_log_level(s: &str) -> i32 {
    match s {
        "debug" | "DEBUG" => 1,
        "info" | "INFO" => 2,
        "warn" | "WARN" => 3,
        "trace" | "TRACE" => 4,
        "critical" | "CRITICAL" => 5,
        "error" | "ERROR" => 6,
        _ => 0,
    }
}

/// Maps `diagnosticspb.LogLevel` discriminant to `strings.ToUpper(level.String())`.
// glue: Go strings.ToUpper(diagnosticspb.LogLevel.String())
fn log_level_to_upper_str(level: i32) -> Cow<'static, str> {
    match level {
        0 => Cow::Borrowed("UNKNOWN"),
        1 => Cow::Borrowed("DEBUG"),
        2 => Cow::Borrowed("INFO"),
        3 => Cow::Borrowed("WARN"),
        4 => Cow::Borrowed("TRACE"),
        5 => Cow::Borrowed("CRITICAL"),
        6 => Cow::Borrowed("ERROR"),
        other => Cow::Owned(other.to_string()),
    }
}

/// Formats a Unix millisecond timestamp as Go `"2006/01/02 15:04:05.000"` in server local TZ.
// glue: Go time.UnixMilli(ms).Format("2006/01/02 15:04:05.000")
fn format_cluster_log_time(ms: i64) -> String {
    format_cluster_log_time_in(ms, &gotime::local())
}

// glue: helper for format_cluster_log_time allowing fixed non-UTC zone unit tests
fn format_cluster_log_time_in(ms: i64, loc: &Arc<gotime::Location>) -> String {
    let sec = ms.div_euclid(1000);
    let sub_ms = ms.rem_euclid(1000);
    let t = gotime::unix(sec, sub_ms * gotime::MILLISECOND).in_loc(loc);
    let (y, m, d) = t.date();
    let (h, min, s) = t.clock();
    format!("{y:04}/{m:02}/{d:02} {h:02}:{min:02}:{s:02}.{sub_ms:03}")
}

/// `clusterLogRetriever` (`pkg/executor/memtable_reader.go:361-610`).
pub(crate) struct ClusterLogRetriever {
    table: Arc<TableInfo>,
    columns: Vec<Arc<ColumnInfo>>,
    is_drained: bool,
    retrieving: bool,
    heap: LogResponseHeap,
    extractor: ClusterLogTableExtractor,
    has_process_priv: bool,
    cluster_topo: ClusterTopologyInput,
    store: Option<Arc<dyn tidb_kv::kv::Storage>>,
}

impl ClusterLogRetriever {
    // glue: constructor capturing session state in build_mem_table (N2)
    pub(crate) fn new(
        table: Arc<TableInfo>,
        columns: Vec<Arc<ColumnInfo>>,
        extractor: ClusterLogTableExtractor,
        has_process_priv: bool,
        cluster_topo: ClusterTopologyInput,
        store: Option<Arc<dyn tidb_kv::kv::Storage>>,
    ) -> Self {
        Self {
            table,
            columns,
            is_drained: false,
            retrieving: false,
            heap: LogResponseHeap::default(),
            extractor,
            has_process_priv,
            cluster_topo,
            store,
        }
    }

    /// `clusterLogRetriever.initialize` (`pkg/executor/memtable_reader.go:408-454`).
    // go: clusterLogRetriever.initialize L2 (uses DiagStorage::search_log streams instead of Go channels, N2)
    async fn initialize(
        &mut self,
        stmt_ctx: Option<&StatementContext>,
    ) -> Result<Vec<LogStreamResult>, Error> {
        if !self.has_process_priv {
            return Err(ErrSpecificAccessDenied.gen_with_stack_by_args(go_args!("PROCESS")));
        }
        let servers_info =
            get_cluster_server_info(&self.cluster_topo, self.store.as_deref(), stmt_ctx).await?;
        let filtered = filter_cluster_server_info(
            servers_info,
            &self.extractor.node_types,
            &self.extractor.instances,
        );
        let levels: Vec<i32> = self
            .extractor
            .log_levels
            .iter()
            .map(|l| parse_log_level(l))
            .collect();

        if self.extractor.start_time == 0 {
            return Err(tidb_base::errors::new(
                "denied to scan logs, please specified the start time, such as `time > '2020-01-01 00:00:00'`",
            ));
        }
        if self.extractor.end_time == 0 {
            return Err(tidb_base::errors::new(
                "denied to scan logs, please specified the end time, such as `time < '2020-01-01 00:00:00'`",
            ));
        }
        if self.extractor.patterns.is_empty()
            && levels.is_empty()
            && self.extractor.instances.is_empty()
            && self.extractor.node_types.is_empty()
        {
            return Err(tidb_base::errors::new(
                "denied to scan full logs (use `SELECT * FROM cluster_log WHERE message LIKE '%'` explicitly if intentionally)",
            ));
        }

        let req = DiagSearchLogRequest {
            start_time: self.extractor.start_time,
            end_time: self.extractor.end_time,
            levels,
            patterns: self.extractor.patterns.clone(),
            target: 0,
        };
        self.start_retrieving(&filtered, &req, stmt_ctx).await
    }

    /// `clusterLogRetriever.startRetrieving` (`pkg/executor/memtable_reader.go:456-536`).
    // go: clusterLogRetriever.startRetrieving L2 (opens DiagLogStream per node via DiagStorage::search_log and pulls first batch concurrently)
    async fn start_retrieving(
        &mut self,
        servers_info: &[ClusterServerInfo],
        req: &DiagSearchLogRequest,
        stmt_ctx: Option<&StatementContext>,
    ) -> Result<Vec<LogStreamResult>, Error> {
        let Some(diag) = self.store.as_ref().and_then(|s| s.diag_storage()) else {
            return Ok(Vec::new());
        };
        let mut futs = Vec::new();
        for srv in servers_info {
            if srv.status_addr.is_empty() {
                if let Some(sc) = stmt_ctx {
                    sc.append_warning(tidb_base::errors::new_no_stack_error(format!(
                        "{} node {} does not contain status address",
                        srv.server_type, srv.address
                    )));
                }
                continue;
            }
            let remote = if srv.server_type == "tidb" || srv.server_type == "tiproxy" {
                srv.status_addr.clone()
            } else {
                srv.address.clone()
            };
            let typ = srv.server_type.clone();
            let addr = srv.address.clone();
            let req_cloned = req.clone();
            futs.push(async move {
                match diag.search_log(&remote, req_cloned).await {
                    Ok(mut stream) => match stream.next().await {
                        Some(Ok(msgs)) => LogStreamResult {
                            stream: Some(stream),
                            addr,
                            typ,
                            messages: VecDeque::from(msgs),
                            err: None,
                        },
                        Some(Err(err)) => LogStreamResult {
                            stream: None,
                            addr,
                            typ,
                            messages: VecDeque::new(),
                            err: Some(err),
                        },
                        None => LogStreamResult {
                            stream: None,
                            addr,
                            typ,
                            messages: VecDeque::new(),
                            err: None,
                        },
                    },
                    Err(err) => LogStreamResult {
                        stream: None,
                        addr,
                        typ,
                        messages: VecDeque::new(),
                        err: Some(err),
                    },
                }
            });
        }
        Ok(futures::future::join_all(futs).await)
    }

    /// `clusterLogRetriever.retrieve` (`pkg/executor/memtable_reader.go:538-599`).
    // go: clusterLogRetriever.retrieve L2 (pulls subsequent batches lazily from DiagLogStream and projects output columns, N2)
    pub(crate) async fn retrieve(
        &mut self,
        stmt_ctx: Option<&StatementContext>,
    ) -> Result<Vec<Vec<Datum>>, Error> {
        if self.extractor.skip_request || self.is_drained {
            return Ok(Vec::new());
        }
        if !self.retrieving {
            self.retrieving = true;
            let results = match self.initialize(stmt_ctx).await {
                Ok(res) => res,
                Err(err) => {
                    self.is_drained = true;
                    return Err(err);
                }
            };
            self.heap = LogResponseHeap::default();
            for res in results {
                if let Some(err) = res.err {
                    if let Some(sc) = stmt_ctx {
                        sc.append_warning(err);
                    }
                    continue;
                }
                if res.messages.is_empty() {
                    continue;
                }
                self.heap.push(res);
            }
            self.heap.heap_init();
        }

        let mut final_rows = Vec::new();
        while self.heap.len() > 0 && final_rows.len() < CLUSTER_LOG_BATCH_SIZE {
            let mut min_item = self.heap.heap_pop().unwrap();
            let head = min_item.messages.pop_front().unwrap();
            final_rows.push(vec![
                new_string_datum(format_cluster_log_time(head.time)),
                new_string_datum(min_item.typ.as_str()),
                new_string_datum(min_item.addr.as_str()),
                new_string_datum(log_level_to_upper_str(head.level).as_ref()),
                new_string_datum(head.message),
            ]);
            if min_item.messages.is_empty() {
                if let Some(mut stream) = min_item.stream.take()
                    && let Some(next_batch) = stream.next().await
                {
                    match next_batch {
                        Ok(msgs) if !msgs.is_empty() => {
                            min_item.messages = VecDeque::from(msgs);
                            min_item.stream = Some(stream);
                            self.heap.heap_push(min_item);
                        }
                        Ok(_) => {
                            // Go `memtable_reader.go:587`: an empty batch drops this node from the heap.
                        }
                        Err(err) => {
                            if let Some(sc) = stmt_ctx {
                                sc.append_warning(err);
                            }
                        }
                    }
                }
            } else {
                self.heap.heap_push(min_item);
            }
        }
        self.is_drained = self.heap.len() == 0;
        Ok(adjust_columns(&final_rows, &self.columns, &self.table))
    }

    /// `clusterLogRetriever.close` (`pkg/executor/memtable_reader.go:601-606`).
    // go: clusterLogRetriever.close L2 (drops active DiagLogStreams to cancel tonic RPCs)
    pub(crate) fn close(&mut self) -> Result<(), Error> {
        self.heap.0.clear();
        self.is_drained = true;
        Ok(())
    }

    /// `clusterLogRetriever.getRuntimeStats` (`pkg/executor/memtable_reader.go:608-610`).
    // go: clusterLogRetriever.getRuntimeStats L1
    pub(crate) fn get_runtime_stats(&self) -> Option<Box<dyn RuntimeStats>> {
        None
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use tidb_execdetails::execdetails::{
        ConcurrencyInfo, RuntimeStatsColl, RuntimeStatsWithConcurrencyInfo,
    };
    use tidb_memory::sqlkiller::SqlKiller;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

    use super::*;

    struct DummyAcc;
    impl GlobalVarAccessor for DummyAcc {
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

    #[tokio::test]
    async fn dummy_closer_cacheable_tables_and_close_registers_runtime_stats() {
        let mut closer = DummyCloser;
        assert!(closer.close().is_ok());
        assert!(closer.get_runtime_stats().is_none());

        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let coll = RuntimeStatsColl::new(None);
        vars.stmt_ctx_mut().runtime_stats_coll = Some(Arc::clone(&coll));
        let killer = Arc::new(SqlKiller::default());
        let closed = Arc::new(AtomicBool::new(false));
        let custom = RuntimeStatsWithConcurrencyInfo::default();
        custom.set_concurrency_info(&[ConcurrencyInfo::new("test_memtable", 3)]);

        let mut exec = MemTableReaderExec::new(
            &vars,
            &killer,
            None,
            42,
            Arc::new(TableInfo::default()),
            Retriever::CustomStats {
                stats: Some(Box::new(custom)),
                closed: Arc::clone(&closed),
                close_err: None,
            },
        );

        for cacheable in [
            "cluster_config",
            "cluster_info",
            "cluster_systeminfo",
            "cluster_load",
            "cluster_hardware",
        ] {
            assert!(
                exec.is_inspection_cacheable_table(cacheable),
                "{cacheable} must be inspection-cacheable"
            );
        }
        for non_cacheable in [
            "tables",
            "cluster_log",
            "metrics_tables",
            "tidb_servers_info",
        ] {
            assert!(
                !exec.is_inspection_cacheable_table(non_cacheable),
                "{non_cacheable} must not be inspection-cacheable"
            );
        }

        exec.close().await.unwrap();
        assert!(closed.load(Ordering::SeqCst));
        let registered = coll.get_root_stats(42).string();
        assert!(
            registered.contains("test_memtable:3"),
            "expected registered retriever stats in root stats, got: {registered}"
        );
    }

    #[tokio::test]
    async fn d1215_p4_inspection_table_cache_hits_and_replays_errors() {
        use std::sync::atomic::AtomicUsize;
        use tidb_expression::{Column, new_schema};
        use tidb_parser::model::CIStr;
        use tidb_types::field_type::new_field_type;

        let cache: InspectionTableCache = Arc::new(parking_lot::Mutex::new(HashMap::new()));
        let mut vars = SessionVars::new(Box::new(DummyAcc));
        vars.inspection_table_cache = Some(Arc::clone(&cache));
        let killer = Arc::new(SqlKiller::default());
        let ft = new_field_type(mysql::TypeVarchar);
        let schema = new_schema(vec![Arc::new(Column {
            unique_id: 1,
            ret_type: Arc::new(ft.clone()),
            ..Column::default()
        })]);
        let ctx = ExecCtx::new(Arc::new(tidb_sessionctx::stmtctx::new_stmt_ctx()));

        // 1. Cacheable table (`cluster_config`): second executor hits cache without re-invoking retriever.
        let calls = Arc::new(AtomicUsize::new(0));
        let tbl = Arc::new(TableInfo {
            name: CIStr::new(TableClusterConfig),
            ..TableInfo::default()
        });
        let mut exec1 = MemTableReaderExec::new(
            &vars,
            &killer,
            Some(schema.clone()),
            1,
            Arc::clone(&tbl),
            Retriever::CustomCacheable {
                calls: Arc::clone(&calls),
                result: Ok(vec![vec![new_string_datum("row1")]]),
                returned: false,
            },
        );
        let mut chk = tidb_chunk::chunk::new_chunk_with_capacity(std::slice::from_ref(&ft), 4);
        exec1.next(&ctx, &mut chk).await.unwrap();
        assert_eq!(chk.num_rows(), 1);
        assert_eq!(chk.get_row(0).get_string(0), b"row1");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        // Second Next() on same executor returns EOF (0 rows).
        exec1.next(&ctx, &mut chk).await.unwrap();
        assert_eq!(chk.num_rows(), 0);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Fresh executor for same table hits cache and never calls retriever.
        let mut exec2 = MemTableReaderExec::new(
            &vars,
            &killer,
            Some(schema.clone()),
            2,
            Arc::clone(&tbl),
            Retriever::CustomCacheable {
                calls: Arc::clone(&calls),
                result: Ok(vec![vec![new_string_datum("should_not_run")]]),
                returned: false,
            },
        );
        exec2.next(&ctx, &mut chk).await.unwrap();
        assert_eq!(chk.num_rows(), 1);
        assert_eq!(chk.get_row(0).get_string(0), b"row1");
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // 2. Cached error is preserved (structured Error) and replayed on cache hit.
        let err_calls = Arc::new(AtomicUsize::new(0));
        let err_tbl = Arc::new(TableInfo {
            name: CIStr::new(TableClusterLoad),
            ..TableInfo::default()
        });
        let sample_err = ErrSpecificAccessDenied.gen_with_stack_by_args(go_args!["PROCESS"]);
        let mut exec_err1 = MemTableReaderExec::new(
            &vars,
            &killer,
            Some(schema.clone()),
            3,
            Arc::clone(&err_tbl),
            Retriever::CustomCacheable {
                calls: Arc::clone(&err_calls),
                result: Err(sample_err.clone()),
                returned: false,
            },
        );
        let got_err1 = exec_err1.next(&ctx, &mut chk).await.unwrap_err();
        assert!(got_err1.equal(&ErrSpecificAccessDenied));
        assert_eq!(err_calls.load(Ordering::SeqCst), 1);

        let mut exec_err2 = MemTableReaderExec::new(
            &vars,
            &killer,
            Some(schema.clone()),
            4,
            Arc::clone(&err_tbl),
            Retriever::CustomCacheable {
                calls: Arc::clone(&err_calls),
                result: Ok(Vec::new()),
                returned: false,
            },
        );
        let got_err2 = exec_err2.next(&ctx, &mut chk).await.unwrap_err();
        assert!(got_err2.equal(&ErrSpecificAccessDenied));
        assert_eq!(err_calls.load(Ordering::SeqCst), 1);

        // 3. Non-cacheable table (`cluster_log`) bypasses cache even when cache is active.
        let log_calls = Arc::new(AtomicUsize::new(0));
        let log_tbl = Arc::new(TableInfo {
            name: CIStr::new(TableClusterLog),
            ..TableInfo::default()
        });
        for id in [5, 6] {
            let mut exec_log = MemTableReaderExec::new(
                &vars,
                &killer,
                Some(schema.clone()),
                id,
                Arc::clone(&log_tbl),
                Retriever::CustomCacheable {
                    calls: Arc::clone(&log_calls),
                    result: Ok(vec![vec![new_string_datum("log_row")]]),
                    returned: false,
                },
            );
            exec_log.next(&ctx, &mut chk).await.unwrap();
            assert_eq!(chk.num_rows(), 1);
        }
        assert_eq!(log_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn csd6_cluster_config_retriever_priv_skip_hidden_and_partial_errors() {
        use std::collections::HashMap;
        use std::time::Duration;
        use tidb_kv::diag::{
            DiagHttpResponse, DiagLockWaitEntry, DiagLogStream, DiagPdMembers, DiagRegionInfo,
            DiagResourceGroup, DiagSearchLogRequest, DiagServerInfoItem, DiagStorage,
            DiagStoreMeta,
        };
        use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
        use tidb_kv::version::Version;

        struct CfgMockStore {
            responses: HashMap<(String, String), Result<DiagHttpResponse, String>>,
        }

        impl DiagStorage for CfgMockStore {
            fn get_all_stores(&self, _: bool) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async {
                    Ok(vec![
                        DiagStoreMeta {
                            id: 1,
                            address: "10.0.0.3:20160".to_owned(),
                            status_address: "10.0.0.3:20180".to_owned(),
                            state: 0,
                            version: "v8.5.8".to_owned(),
                            ..DiagStoreMeta::default()
                        },
                        DiagStoreMeta {
                            id: 2,
                            address: "10.0.0.4:20160".to_owned(),
                            status_address: String::new(),
                            state: 0,
                            version: "v8.5.8".to_owned(),
                            ..DiagStoreMeta::default()
                        },
                    ])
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
                addr: &'a str,
                path: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                let res = self
                    .responses
                    .get(&(addr.to_owned(), path.to_owned()))
                    .cloned()
                    .unwrap_or_else(|| {
                        Ok(DiagHttpResponse {
                            status: 404,
                            body: b"not found".to_vec(),
                        })
                    });
                Box::pin(async move { res.map_err(tidb_base::errors::new) })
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

        impl Storage for CfgMockStore {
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
                "cfg-mock".to_owned()
            }
            fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
                Box::pin(async { Ok(Version { ver: 1 }) })
            }
            fn name(&self) -> String {
                "cfg-mock".to_owned()
            }
            fn describe(&self) -> String {
                "cfg-mock".to_owned()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
            fn diag_storage(&self) -> Option<&dyn DiagStorage> {
                Some(self)
            }
        }

        // 1. SkipRequest wins over missing CONFIG priv (Go memtable_reader.go:172,185).
        let mut skip_r = ClusterConfigRetriever::new(
            ClusterTableExtractor {
                skip_request: true,
                ..ClusterTableExtractor::default()
            },
            false,
            ClusterTopologyInput::default(),
            None,
        );
        assert!(skip_r.retrieve(None).await.unwrap().is_empty());

        // 2. Missing CONFIG priv -> 1227 Access denied.
        let mut no_priv = ClusterConfigRetriever::new(
            ClusterTableExtractor::default(),
            false,
            ClusterTopologyInput::default(),
            None,
        );
        let err = no_priv.retrieve(None).await.unwrap_err();
        assert!(
            err.to_string().contains("CONFIG"),
            "expected CONFIG access denied, got {err}"
        );

        // 3. Multi-node fetch: hidden config skipped, strings unquoted, non-strings JSON-marshaled,
        //    missing status_addr & failing node produce SQL warnings while keeping surviving rows.
        let mut responses = HashMap::new();
        responses.insert(
            ("10.0.0.2:2379".to_owned(), "/pd/api/v1/status".to_owned()),
            Ok(DiagHttpResponse {
                status: 200,
                body: br#"{"version":"v8.5.8","git_hash":"pdh","start_timestamp":1700000000}"#
                    .to_vec(),
            }),
        );
        responses.insert(
            ("10.0.0.2:2379".to_owned(), "/pd/api/v1/config".to_owned()),
            Ok(DiagHttpResponse {
                status: 200,
                body: br#"{"log":{"level":"info"},"max-retries":3,"security":{"cluster-ssl-key":"secret"}}"#.to_vec(),
            }),
        );
        responses.insert(
            ("10.0.0.3:20180".to_owned(), "/config".to_owned()),
            Err("tikv status unreachable".to_owned()),
        );
        let store: Arc<dyn Storage> = Arc::new(CfgMockStore { responses });
        let sc = tidb_sessionctx::stmtctx::new_stmt_ctx();
        let mut cfg_r = ClusterConfigRetriever::new(
            ClusterTableExtractor::default(),
            true,
            ClusterTopologyInput::default(),
            Some(store),
        );
        let rows = cfg_r.retrieve(Some(&sc)).await.unwrap();
        // PD has 2 non-hidden keys ("log.level", "max-retries"); hidden "security.cluster-ssl-key" filtered?
        // Verify log.level="info" (unquoted) and max-retries="3".
        assert!(rows.iter().any(|r| {
            r[0].get_string() == b"pd"
                && r[1].get_string() == b"10.0.0.2:2379"
                && r[2].get_string() == b"log.level"
                && r[3].get_string() == b"info"
        }));
        assert!(
            rows.iter()
                .any(|r| { r[2].get_string() == b"max-retries" && r[3].get_string() == b"3" })
        );
        // Two warnings: tikv 10.0.0.4 missing status address + tikv 10.0.0.3 HTTP failure.
        assert_eq!(sc.warning_count(), 2);
        assert!(cfg_r.retrieve(Some(&sc)).await.unwrap().is_empty());

        // 4. parse_failpoint_server_info parses Go semicolon/comma format.
        let parsed = parse_failpoint_server_info(
            "tidb,127.0.0.1:4000,127.0.0.1:10080;pd,127.0.0.1:2379,127.0.0.1:2379",
        );
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].server_type, "tidb");
        assert_eq!(parsed[0].address, "127.0.0.1:4000");
        assert_eq!(parsed[0].status_addr, "127.0.0.1:10080");
        assert_eq!(parsed[1].server_type, "pd");
    }

    #[tokio::test]
    async fn csd2b_tikv_region_peers_retriever_covers_filters_and_statuses() {
        use std::sync::Mutex;
        use std::time::Duration;
        use tidb_kv::diag::{
            DiagHttpResponse, DiagLockWaitEntry, DiagLogStream, DiagPdMembers, DiagRegionInfo,
            DiagResourceGroup, DiagSearchLogRequest, DiagServerInfoItem, DiagStorage,
            DiagStoreMeta,
        };
        use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
        use tidb_kv::version::Version;

        struct PeersMockStore {
            responses: HashMap<String, DiagHttpResponse>,
            seen_paths: Mutex<Vec<String>>,
        }

        impl DiagStorage for PeersMockStore {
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

        impl Storage for PeersMockStore {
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
                "peers-mock".to_owned()
            }
            fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
                Box::pin(async { Ok(Version { ver: 1 }) })
            }
            fn name(&self) -> String {
                "peers-mock".to_owned()
            }
            fn describe(&self) -> String {
                "peers-mock".to_owned()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
            fn diag_storage(&self) -> Option<&dyn DiagStorage> {
                Some(self)
            }
        }

        // 1. skip_request -> empty immediately without storage.
        let mut skip_r = TikvRegionPeersRetriever::new(
            TikvRegionPeersExtractor {
                skip_request: true,
                ..TikvRegionPeersExtractor::default()
            },
            None,
        );
        assert!(skip_r.retrieve().await.unwrap().is_empty());

        // 2. Non-TiKV storage -> exact Go error string.
        let mut no_tikv = TikvRegionPeersRetriever::new(TikvRegionPeersExtractor::default(), None);
        assert_eq!(
            no_tikv.retrieve().await.unwrap_err().to_string(),
            "Information about hot region can be gotten only when the storage is TiKV"
        );

        let reg10 = r#"{"id":10,"peers":[{"id":101,"store_id":1,"is_learner":false},{"id":102,"store_id":2,"is_learner":false},{"id":103,"store_id":3,"is_learner":true}],"leader":{"id":101,"store_id":1},"down_peers":[{"peer":{"id":102,"store_id":2},"down_seconds":45}],"pending_peers":[{"id":103,"store_id":3,"is_learner":true}]}"#;
        let reg20 = r#"{"id":20,"peers":[{"id":201,"store_id":1,"is_learner":false}],"leader":{"id":201,"store_id":1}}"#;
        let mut responses = HashMap::new();
        responses.insert(
            "/pd/api/v1/regions".to_owned(),
            DiagHttpResponse {
                status: 200,
                body: format!(r#"{{"count":2,"regions":[{reg10},{reg20}]}}"#).into_bytes(),
            },
        );
        responses.insert(
            "/pd/api/v1/regions/store/1".to_owned(),
            DiagHttpResponse {
                status: 200,
                body: format!(r#"{{"count":2,"regions":[{reg10},{reg20}]}}"#).into_bytes(),
            },
        );
        responses.insert(
            "/pd/api/v1/regions/store/2".to_owned(),
            DiagHttpResponse {
                status: 200,
                body: format!(r#"{{"count":1,"regions":[{reg10}]}}"#).into_bytes(),
            },
        );
        responses.insert(
            "/pd/api/v1/region/id/10".to_owned(),
            DiagHttpResponse {
                status: 200,
                body: reg10.as_bytes().to_vec(),
            },
        );
        let mock = Arc::new(PeersMockStore {
            responses,
            seen_paths: Mutex::new(Vec::new()),
        });
        let store: Arc<dyn Storage> = Arc::clone(&mock) as Arc<dyn Storage>;

        // 3. Full scan: NORMAL, DOWN (with down_seconds=45), PENDING (NULL down_seconds).
        let mut full_r = TikvRegionPeersRetriever::new(
            TikvRegionPeersExtractor::default(),
            Some(Arc::clone(&store)),
        );
        let rows = full_r.retrieve().await.unwrap();
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0][0].get_int64(), 10);
        assert_eq!(rows[0][1].get_int64(), 101);
        assert_eq!(rows[0][3].get_int64(), 0);
        assert_eq!(rows[0][4].get_int64(), 1);
        assert_eq!(rows[0][5].get_string(), b"NORMAL");
        assert!(rows[0][6].is_null());
        assert_eq!(rows[1][1].get_int64(), 102);
        assert_eq!(rows[1][4].get_int64(), 0);
        assert_eq!(rows[1][5].get_string(), b"DOWN");
        assert_eq!(rows[1][6].get_int64(), 45);
        assert_eq!(rows[2][1].get_int64(), 103);
        assert_eq!(rows[2][3].get_int64(), 1);
        assert_eq!(rows[2][5].get_string(), b"PENDING");
        assert!(rows[2][6].is_null());
        // Second call returns empty.
        assert!(full_r.retrieve().await.unwrap().is_empty());

        // 4. Filter by store_ids=[1, 2]: deduplicates region 10 and filters out store 3 peer.
        let mut by_store = TikvRegionPeersRetriever::new(
            TikvRegionPeersExtractor {
                store_ids: vec![1, 2],
                ..TikvRegionPeersExtractor::default()
            },
            Some(Arc::clone(&store)),
        );
        let store_rows = by_store.retrieve().await.unwrap();
        assert_eq!(store_rows.len(), 3);
        assert!(store_rows.iter().all(|r| r[2].get_int64() != 3));

        // 5. Filter by region_ids=[10] only -> GetRegionByID(10).
        let mut by_reg = TikvRegionPeersRetriever::new(
            TikvRegionPeersExtractor {
                region_ids: vec![10],
                ..TikvRegionPeersExtractor::default()
            },
            Some(Arc::clone(&store)),
        );
        let reg_rows = by_reg.retrieve().await.unwrap();
        assert_eq!(reg_rows.len(), 3);

        // 6. Filter by both store_ids=[2] and region_ids=[10, 20]: region 20 absent from store 2, no GetRegionByID call.
        mock.seen_paths.lock().unwrap().clear();
        let mut by_both = TikvRegionPeersRetriever::new(
            TikvRegionPeersExtractor {
                store_ids: vec![2],
                region_ids: vec![10, 20],
                ..TikvRegionPeersExtractor::default()
            },
            Some(store),
        );
        let both_rows = by_both.retrieve().await.unwrap();
        assert_eq!(both_rows.len(), 1);
        assert_eq!(both_rows[0][1].get_int64(), 102);
        assert_eq!(
            *mock.seen_paths.lock().unwrap(),
            vec!["/pd/api/v1/regions/store/2".to_owned()]
        );
    }

    #[tokio::test]
    async fn csd4_hot_regions_and_history_retrievers() {
        use std::sync::Mutex;
        use tidb_infoschema::builder::new_builder;
        use tidb_infoschema::infoschema_v2::{Ctx, new_data};
        use tidb_kv::diag::{
            DiagHttpResponse, DiagLockWaitEntry, DiagLogStream, DiagPdMember, DiagPdMembers,
            DiagRegionInfo, DiagResourceGroup, DiagSearchLogRequest, DiagServerInfoItem,
            DiagStorage, DiagStoreMeta,
        };
        use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
        use tidb_kv::version::Version;
        use tidb_model::{DBInfo, IndexInfo, StatePublic};
        use tidb_parser::model::CIStr;
        use tidb_planner::core::memtable_predicate_extractor::HotRegionsHistoryTableExtractor;

        struct MockCsd4Store {
            pd_http: HashMap<String, DiagHttpResponse>,
            node_http: HashMap<String, Result<DiagHttpResponse, String>>,
            regions: HashMap<u64, DiagRegionInfo>,
            members: Vec<DiagPdMember>,
            seen_nodes: Mutex<Vec<(String, String)>>,
        }

        impl DiagStorage for MockCsd4Store {
            fn get_all_stores(&self, _: bool) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_cached_tikv_stores(&self) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
            }
            fn get_store(&self, _: u64) -> KvFuture<'_, DiagStoreMeta> {
                Box::pin(async { Err(tidb_base::errors::new("unused")) })
            }
            fn get_region_by_id(&self, region_id: u64) -> KvFuture<'_, Option<DiagRegionInfo>> {
                let r = self.regions.get(&region_id).cloned();
                Box::pin(async move { Ok(r) })
            }
            fn get_members(&self) -> KvFuture<'_, DiagPdMembers> {
                let m = DiagPdMembers {
                    members: self.members.clone(),
                    leader: self.members.first().cloned(),
                };
                Box::pin(async move { Ok(m) })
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
                let resp = self.pd_http.get(path).cloned().unwrap_or(DiagHttpResponse {
                    status: 404,
                    body: b"not found".to_vec(),
                });
                Box::pin(async move { Ok(resp) })
            }
            fn http_get_node<'a>(
                &'a self,
                addr: &'a str,
                path: &'a str,
                _: &'a [(&'a str, &'a str)],
                body: Option<&'a [u8]>,
                _: std::time::Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                let body_str = body
                    .map(|b| String::from_utf8_lossy(b).into_owned())
                    .unwrap_or_default();
                self.seen_nodes
                    .lock()
                    .unwrap()
                    .push((addr.to_owned(), path.to_owned()));
                let typ = if body_str.contains("\"read\"") {
                    "read"
                } else {
                    "write"
                };
                let key = format!("{addr}|{typ}");
                let res = self.node_http.get(&key).cloned().unwrap_or_else(|| {
                    Ok(DiagHttpResponse {
                        status: 200,
                        body: br#"{"history_hot_region":[]}"#.to_vec(),
                    })
                });
                Box::pin(async move { res.map_err(tidb_base::errors::new) })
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

        impl Storage for MockCsd4Store {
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
                "mock-csd4".to_owned()
            }
            fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
                Box::pin(async { Ok(Version { ver: 1 }) })
            }
            fn name(&self) -> String {
                "mock-csd4".to_owned()
            }
            fn describe(&self) -> String {
                "mock-csd4".to_owned()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
            fn diag_storage(&self) -> Option<&dyn DiagStorage> {
                Some(self)
            }
        }

        // Build InfoSchema with test.t1 (id=100, index idx_a id=1).
        let t1 = Arc::new(TableInfo {
            id: 100,
            dbid: 1,
            name: CIStr::new("t1"),
            state: StatePublic,
            indices: Some(vec![Arc::new(IndexInfo {
                id: 1,
                name: CIStr::new("idx_a"),
                state: StatePublic,
                ..IndexInfo::default()
            })]),
            ..TableInfo::default()
        });
        let mut db = DBInfo {
            id: 1,
            name: CIStr::new("test"),
            state: StatePublic,
            ..DBInfo::default()
        };
        db.deprecated.tables = Some(vec![Arc::clone(&t1)]);
        let mut builder = new_builder(None, None, new_data());
        builder
            .init_with_db_infos(vec![db], Vec::new(), Vec::new(), 1)
            .await
            .unwrap();
        let is: InfoSchemaRef = Arc::new(builder.build(u64::MAX).await);

        let encode_mem_key = |raw: &[u8]| -> Vec<u8> {
            let mut dst = Vec::new();
            tidb_codec::bytes::encode_bytes(&mut dst, raw);
            dst
        };
        let to_hex = |b: &[u8]| -> String { b.iter().map(|x| format!("{x:02X}")).collect() };

        // Region 10: record range of t1 (id=100). Region 20: index 1 range of t1.
        let rec_start_raw = tidb_tablecodec::tablecodec::encode_row_key(
            100,
            &tidb_kv::key::Handle::Int(tidb_kv::key::IntHandle(1)).encoded(),
        );
        let rec_end_raw = tidb_tablecodec::tablecodec::encode_row_key(
            100,
            &tidb_kv::key::Handle::Int(tidb_kv::key::IntHandle(100)).encoded(),
        );
        let idx_start_raw = tidb_tablecodec::tablecodec::encode_table_index_prefix(100, 1);
        let idx_end_raw = tidb_tablecodec::tablecodec::encode_table_index_prefix(100, 2);

        let rec_start_enc = encode_mem_key(&rec_start_raw);
        let rec_end_enc = encode_mem_key(&rec_end_raw);
        let idx_start_enc = encode_mem_key(&idx_start_raw);
        let idx_end_enc = encode_mem_key(&idx_end_raw);

        let mut regions = HashMap::new();
        regions.insert(
            10,
            DiagRegionInfo {
                id: 10,
                start_key: rec_start_enc.clone(),
                end_key: rec_end_enc.clone(),
                leader_store_id: Some(1),
            },
        );
        regions.insert(
            20,
            DiagRegionInfo {
                id: 20,
                start_key: idx_start_enc.clone(),
                end_key: idx_end_enc.clone(),
                leader_store_id: Some(1),
            },
        );

        let mut pd_http = HashMap::new();
        pd_http.insert(
            "/pd/api/v1/hotspot/regions/read".to_owned(),
            DiagHttpResponse {
                status: 200,
                body: br#"{"as_leader":{"1":{"statistics":[{"region_id":10,"hot_degree":5,"flow_bytes":1234.5},{"region_id":999,"hot_degree":1,"flow_bytes":10}]}}}"#.to_vec(),
            },
        );
        pd_http.insert(
            "/pd/api/v1/hotspot/regions/write".to_owned(),
            DiagHttpResponse {
                status: 200,
                body: br#"{"as_leader":{"1":{"statistics":[{"region_id":20,"hot_degree":9,"flow_bytes":5678}]}}}"#.to_vec(),
            },
        );

        let rec_sk_hex = to_hex(&rec_start_enc);
        let rec_ek_hex = to_hex(&rec_end_enc);
        let idx_sk_hex = to_hex(&idx_start_enc);
        let idx_ek_hex = to_hex(&idx_end_enc);

        let mut node_http = HashMap::new();
        node_http.insert(
            "pd1:2379|read".to_owned(),
            Ok(DiagHttpResponse {
                status: 200,
                body: format!(
                    r#"{{"history_hot_region":[{{"update_time":1700000002000,"region_id":10,"store_id":1,"peer_id":11,"is_learner":false,"is_leader":true,"hot_region_type":"read","hot_degree":7,"flow_bytes":100.5,"key_rate":20.0,"query_rate":5.0,"start_key":"{rec_sk_hex}","end_key":"{rec_ek_hex}"}}]}}"#
                )
                .into_bytes(),
            }),
        );
        node_http.insert(
            "pd2:2379|write".to_owned(),
            Ok(DiagHttpResponse {
                status: 200,
                body: format!(
                    r#"{{"history_hot_region":[{{"update_time":1700000001000,"region_id":20,"store_id":2,"peer_id":22,"is_learner":true,"is_leader":false,"hot_region_type":"write","hot_degree":3,"flow_bytes":250.0,"key_rate":30.0,"query_rate":6.0,"start_key":"{idx_sk_hex}","end_key":"{idx_ek_hex}"}}]}}"#
                )
                .into_bytes(),
            }),
        );
        node_http.insert(
            "pd2:2379|read".to_owned(),
            Err("pd2 read timeout".to_owned()),
        );

        let store = Arc::new(MockCsd4Store {
            pd_http,
            node_http,
            regions,
            members: vec![
                DiagPdMember {
                    name: "pd1".into(),
                    client_urls: vec!["http://pd1:2379".into()],
                    ..DiagPdMember::default()
                },
                DiagPdMember {
                    name: "pd2".into(),
                    client_urls: vec!["http://pd2:2379".into()],
                    ..DiagPdMember::default()
                },
            ],
            seen_nodes: Mutex::new(Vec::new()),
        });

        // 1. TIDB_HOT_REGIONS via MemTableRetriever (missing region 999 skipped; read record + write index returned).
        let hot_meta = Arc::clone(
            is.table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new(TableTiDBHotRegions),
            )
            .await
            .unwrap()
            .meta(),
        );
        let mut hot_r = MemTableRetriever::new(
            Arc::clone(&hot_meta),
            hot_meta.columns.clone().unwrap_or_default(),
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
        let hot_rows = hot_r.retrieve().await.unwrap();
        assert_eq!(hot_rows.len(), 2);
        // Row 0: read on record of test.t1
        assert_eq!(hot_rows[0][0].get_int64(), 100);
        assert!(hot_rows[0][1].is_null() && hot_rows[0][4].is_null());
        assert_eq!(hot_rows[0][2].get_string(), b"test");
        assert_eq!(hot_rows[0][3].get_string(), b"t1");
        assert_eq!(hot_rows[0][5].get_uint64(), 10);
        assert_eq!(hot_rows[0][6].get_string(), b"read");
        assert_eq!(hot_rows[0][7].get_int64(), 5);
        assert_eq!(hot_rows[0][9].get_uint64(), 1234);
        // Row 1: write on idx_a of test.t1
        assert_eq!(hot_rows[1][0].get_int64(), 100);
        assert_eq!(hot_rows[1][1].get_int64(), 1);
        assert_eq!(hot_rows[1][4].get_string(), b"idx_a");
        assert_eq!(hot_rows[1][5].get_uint64(), 20);
        assert_eq!(hot_rows[1][6].get_string(), b"write");
        assert_eq!(hot_rows[1][7].get_int64(), 9);
        assert_eq!(hot_rows[1][9].get_uint64(), 5678);

        // 2. TIDB_HOT_REGIONS_HISTORY: privilege denied (1227), missing start/end time, skip_request, and multi-PD heap merge + warning.
        let hist_meta = Arc::clone(
            is.table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new(TableTiDBHotRegionsHistory),
            )
            .await
            .unwrap()
            .meta(),
        );
        let all_cols = hist_meta.columns.clone().unwrap_or_default();
        let sc = Arc::new(tidb_sessionctx::stmtctx::new_stmt_ctx());
        let ctx = ExecCtx::new(Arc::clone(&sc));

        let mut no_priv = HotRegionsHistoryRetriever::new(
            Arc::clone(&hist_meta),
            all_cols.clone(),
            HotRegionsHistoryTableExtractor::default(),
            Arc::clone(&is),
            Some(Arc::clone(&store) as Arc<dyn Storage>),
            false,
            gotime::utc(),
        );
        let priv_err = no_priv.retrieve(&ctx).await.unwrap_err();
        assert!(
            String::from_utf8_lossy(&priv_err.error()).contains("PROCESS"),
            "{priv_err}"
        );

        let mut no_start = HotRegionsHistoryRetriever::new(
            Arc::clone(&hist_meta),
            all_cols.clone(),
            HotRegionsHistoryTableExtractor::default(),
            Arc::clone(&is),
            Some(Arc::clone(&store) as Arc<dyn Storage>),
            true,
            gotime::utc(),
        );
        let start_err = no_start.retrieve(&ctx).await.unwrap_err();
        assert!(
            String::from_utf8_lossy(&start_err.error()).contains("start time"),
            "{start_err}"
        );

        let mut ex_ok = HotRegionsHistoryTableExtractor::default();
        ex_ok.start_time = 1_700_000_000_000;
        ex_ok.end_time = 1_700_000_010_000;
        ex_ok.hot_region_types.insert("read".to_owned());
        ex_ok.hot_region_types.insert("write".to_owned());

        // Pass a non-UTC session time zone (UTC-05:00) to verify UPDATE_TIME follows Go's
        // host-local `time.UnixMilli` wall clock (Go discards `updateTimestamp.In(tz)`).
        let session_tz = gotime::fixed_zone("UTC-05:00", -5 * 3600);
        let mut hist_r = HotRegionsHistoryRetriever::new(
            Arc::clone(&hist_meta),
            all_cols,
            ex_ok,
            is,
            Some(Arc::clone(&store) as Arc<dyn Storage>),
            true,
            session_tz,
        );
        let hist_rows = hist_r.retrieve(&ctx).await.unwrap();
        // Heap orders pd2's ts=1700000001000 (write, idx_a) BEFORE pd1's ts=1700000002000 (read, record)!
        assert_eq!(hist_rows.len(), 2);
        let assert_local_wall_clock = |actual: &tidb_types::time::Time, ms: i64| {
            let expected = gotime::unix(
                ms.div_euclid(1000),
                ms.rem_euclid(1000) * gotime::MILLISECOND,
            )
            .in_loc(&gotime::local());
            let (ey, em, ed) = expected.date();
            let (eh, emin, es) = expected.clock();
            assert_eq!(actual.year() as i64, ey);
            assert_eq!(actual.month() as i64, em);
            assert_eq!(actual.day() as i64, ed);
            assert_eq!(actual.hour() as i64, eh);
            assert_eq!(actual.minute() as i64, emin);
            assert_eq!(actual.second() as i64, es);
            assert_eq!(actual.fsp(), 0);
        };
        assert_local_wall_clock(&hist_rows[0][0].get_mysql_time(), 1_700_000_001_000);
        assert_local_wall_clock(&hist_rows[1][0].get_mysql_time(), 1_700_000_002_000);
        assert_eq!(hist_rows[0][1].get_string(), b"TEST");
        assert_eq!(hist_rows[0][2].get_string(), b"T1");
        assert_eq!(hist_rows[0][4].get_string(), b"IDX_A");
        assert_eq!(hist_rows[0][5].get_int64(), 1);
        assert_eq!(hist_rows[0][6].get_int64(), 20);
        assert_eq!(hist_rows[0][9].get_int64(), 1); // is_learner
        assert_eq!(hist_rows[0][10].get_int64(), 0); // is_leader
        assert_eq!(hist_rows[0][11].get_string(), b"WRITE");
        assert_eq!(hist_rows[1][1].get_string(), b"TEST");
        assert_eq!(hist_rows[1][2].get_string(), b"T1");
        assert!(hist_rows[1][4].is_null() && hist_rows[1][5].is_null());
        assert_eq!(hist_rows[1][6].get_int64(), 10);
        assert_eq!(hist_rows[1][11].get_string(), b"READ");
        assert!(hist_r.retrieve(&ctx).await.unwrap().is_empty());
        // Per-PD error on pd2|read recorded as statement warning.
        assert!(sc.warning_count() >= 1);
        assert_eq!(store.seen_nodes.lock().unwrap().len(), 4);
    }

    #[tokio::test]
    async fn csd7a_cluster_server_info_and_log_retrievers() {
        use std::collections::HashMap;
        use std::sync::Mutex;
        use tidb_infoschema::builder::new_builder;
        use tidb_infoschema::infoschema_v2::{Ctx, new_data};
        use tidb_kv::diag::{
            DiagHttpResponse, DiagLockWaitEntry, DiagPdMember, DiagPdMembers, DiagRegionInfo,
            DiagResourceGroup, DiagServerInfoItem, DiagStorage, DiagStoreMeta,
        };
        use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
        use tidb_kv::version::Version;
        use tidb_parser::model::CIStr;

        type LogBatchMap = HashMap<String, Vec<Result<Vec<DiagLogMessage>, String>>>;

        struct MockCsd7aStore {
            server_info: HashMap<String, Result<Vec<DiagServerInfoItem>, String>>,
            log_batches: Mutex<LogBatchMap>,
        }

        impl DiagStorage for MockCsd7aStore {
            fn get_all_stores(&self, _: bool) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async {
                    Ok(vec![
                        DiagStoreMeta {
                            id: 1,
                            address: "10.0.0.3:20160".into(),
                            status_address: "10.0.0.3:20180".into(),
                            version: "8.5.8".into(),
                            state: 0,
                            ..DiagStoreMeta::default()
                        },
                        DiagStoreMeta {
                            id: 2,
                            address: "10.0.0.4:20160".into(),
                            status_address: String::new(), // triggers missing status_addr warning in CLUSTER_LOG
                            version: "8.5.8".into(),
                            state: 0,
                            ..DiagStoreMeta::default()
                        },
                    ])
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
                Box::pin(async {
                    Ok(DiagPdMembers {
                        members: vec![DiagPdMember {
                            name: "pd1".into(),
                            client_urls: vec!["http://10.0.0.2:2379".into()],
                            binary_version: "8.5.8".into(),
                            ..DiagPdMember::default()
                        }],
                        leader: None,
                    })
                })
            }
            fn pd_http_urls(&self) -> KvFuture<'_, Vec<String>> {
                Box::pin(async { Ok(vec!["http://10.0.0.2:2379".into()]) })
            }
            fn pd_http_get<'a>(
                &'a self,
                _: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                Box::pin(async {
                    Ok(DiagHttpResponse {
                        status: 404,
                        body: b"not found".to_vec(),
                    })
                })
            }
            fn http_get_node<'a>(
                &'a self,
                _: &'a str,
                path: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                let resp = if path == "/pd/api/v1/status" {
                    DiagHttpResponse {
                        status: 200,
                        body: br#"{"start_timestamp":1700000000}"#.to_vec(),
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
                addr: &'a str,
                _: i32,
                _: Duration,
            ) -> KvFuture<'a, Vec<DiagServerInfoItem>> {
                let res = self
                    .server_info
                    .get(addr)
                    .cloned()
                    .unwrap_or_else(|| Err(format!("node {addr} down")));
                Box::pin(async move { res.map_err(tidb_base::errors::new) })
            }
            fn search_log<'a>(
                &'a self,
                addr: &'a str,
                _: DiagSearchLogRequest,
            ) -> KvFuture<'a, DiagLogStream> {
                let batches = self
                    .log_batches
                    .lock()
                    .unwrap()
                    .get(addr)
                    .cloned()
                    .unwrap_or_default();
                let stream = futures::stream::iter(
                    batches
                        .into_iter()
                        .map(|r| r.map_err(tidb_base::errors::new)),
                );
                Box::pin(async move { Ok(Box::pin(stream) as DiagLogStream) })
            }
        }

        impl Storage for MockCsd7aStore {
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
                "mock-csd7a".to_owned()
            }
            fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
                Box::pin(async { Ok(Version { ver: 1 }) })
            }
            fn name(&self) -> String {
                "mock-csd7a".to_owned()
            }
            fn describe(&self) -> String {
                "mock-csd7a".to_owned()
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
        let load_meta = Arc::clone(
            is.table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new(TableClusterLoad),
            )
            .await
            .unwrap()
            .meta(),
        );
        let sys_meta = Arc::clone(
            is.table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new(TableClusterSystemInfo),
            )
            .await
            .unwrap()
            .meta(),
        );
        let hw_meta = Arc::clone(
            is.table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new(TableClusterHardware),
            )
            .await
            .unwrap()
            .meta(),
        );
        let log_meta = Arc::clone(
            is.table_by_name(
                Ctx::background(),
                &CIStr::new("information_schema"),
                &CIStr::new(TableClusterLog),
            )
            .await
            .unwrap()
            .meta(),
        );

        let mut server_info = HashMap::new();
        server_info.insert(
            "10.0.0.1:10080".to_owned(),
            Ok(vec![DiagServerInfoItem {
                tp: "cpu".into(),
                name: "cpu".into(),
                pairs: vec![("load1".into(), "0.50".into())],
            }]),
        );
        server_info.insert(
            "10.0.0.2:2379".to_owned(),
            Ok(vec![DiagServerInfoItem {
                tp: "memory".into(),
                name: "virtual".into(),
                pairs: vec![("used".into(), "1024".into())],
            }]),
        );
        // 10.0.0.3:20160 and 10.0.0.4:20160 return error -> appended as warnings.

        let mut log_batches = HashMap::new();
        log_batches.insert(
            "10.0.0.1:10080".to_owned(),
            vec![
                Ok(vec![DiagLogMessage {
                    time: 1_700_000_002_000,
                    level: 2, // INFO
                    message: "tidb second".into(),
                }]),
                Ok(vec![DiagLogMessage {
                    time: 1_700_000_004_000,
                    level: 6, // ERROR
                    message: "tidb fourth".into(),
                }]),
                // Empty non-EOF batch drops the node like Go `memtable_reader.go:587`;
                // the following non-empty batch must not be read.
                Ok(vec![]),
                Ok(vec![DiagLogMessage {
                    time: 1_700_000_005_000,
                    level: 2,
                    message: "tidb after empty batch must be dropped".into(),
                }]),
            ],
        );
        log_batches.insert(
            "10.0.0.2:2379".to_owned(),
            vec![Ok(vec![
                DiagLogMessage {
                    time: 1_700_000_001_000,
                    level: 3, // WARN
                    message: "pd first".into(),
                },
                DiagLogMessage {
                    time: 1_700_000_002_000,
                    level: 1, // DEBUG
                    message: "pd tie-before-tidb".into(),
                },
            ])],
        );
        log_batches.insert(
            "10.0.0.3:20160".to_owned(),
            vec![Err("tikv stream broken".to_owned())],
        );

        let store = Arc::new(MockCsd7aStore {
            server_info,
            log_batches: Mutex::new(log_batches),
        });
        let topo = ClusterTopologyInput {
            tidb_nodes: vec![crate::glue::ServerInfoEntry {
                ddl_id: "tidb-1".into(),
                ip: "10.0.0.1".into(),
                port: 4000,
                status_port: 10080,
                version: "8.5.8".into(),
                ..Default::default()
            }],
            ..ClusterTopologyInput::default()
        };

        // 1. CLUSTER_{HARDWARE,LOAD,SYSTEMINFO}: 1227 enforced BEFORE SkipRequest, including
        //    no-privilege, PROCESS-only (denied on HARDWARE), and CONFIG-only (denied on LOAD/SYSTEMINFO).
        {
            use tidb_base::mysql::{ConfigPriv, PrivilegeType, ProcessPriv};
            use tidb_privilege::{
                Handle, MySQLPrivilege, PrivilegeManager, UserPrivileges, UserRecord,
            };

            let mut mp = MySQLPrivilege::new();
            mp.add_user(UserRecord::new("%", "u_none", PrivilegeType(0)));
            mp.add_user(UserRecord::new("%", "u_proc", ProcessPriv));
            mp.add_user(UserRecord::new("%", "u_cfg", ConfigPriv));
            let h = Arc::new(Handle::new(mp));

            let pm_none = UserPrivileges::new("u_none", "%", Arc::clone(&h));
            let pm_proc = UserPrivileges::new("u_proc", "%", Arc::clone(&h));
            let pm_cfg = UserPrivileges::new("u_cfg", "%", Arc::clone(&h));

            let skip_ex = ClusterTableExtractor {
                skip_request: true,
                ..Default::default()
            };
            type PrivCase<'a> = (
                &'a str,
                &'a Arc<TableInfo>,
                &'a dyn PrivilegeManager,
                Option<&'a str>,
            );
            let priv_cases: [PrivCase<'_>; 7] = [
                (TableClusterHardware, &hw_meta, &pm_none, Some("CONFIG")),
                (TableClusterHardware, &hw_meta, &pm_proc, Some("CONFIG")),
                (TableClusterHardware, &hw_meta, &pm_cfg, None),
                (TableClusterLoad, &load_meta, &pm_none, Some("PROCESS")),
                (TableClusterLoad, &load_meta, &pm_cfg, Some("PROCESS")),
                (TableClusterSystemInfo, &sys_meta, &pm_none, Some("PROCESS")),
                (TableClusterSystemInfo, &sys_meta, &pm_cfg, Some("PROCESS")),
            ];
            for (table_name, meta, pm, want_denied) in priv_cases {
                let (tp, req_priv) = cluster_server_info_type_and_priv(table_name);
                let has_req_priv =
                    tidb_planner::core::logical_plan_builder::has_priv(Some(pm), &[], req_priv);
                let mut r = ClusterServerInfoRetriever::new(
                    Arc::clone(meta),
                    meta.columns.clone().unwrap_or_default(),
                    skip_ex.clone(),
                    tp,
                    has_req_priv,
                    topo.clone(),
                    Some(Arc::clone(&store) as Arc<dyn Storage>),
                );
                match want_denied {
                    Some(priv_name) => {
                        let err = r.retrieve(None).await.unwrap_err();
                        assert_eq!(err.code(), 1227, "{table_name}: {err}");
                        assert!(
                            String::from_utf8_lossy(&err.error()).contains(priv_name),
                            "{table_name}: {err}"
                        );
                    }
                    None => {
                        assert!(
                            r.retrieve(None).await.unwrap().is_empty(),
                            "{table_name} with skip_request and required priv must succeed"
                        );
                    }
                }
            }
        }

        // 2. CLUSTER_LOAD: concurrent fetch, node order preserved (tidb before pd), failed tikv recorded as warnings, projection works.
        let sc_load = tidb_sessionctx::stmtctx::new_stmt_ctx();
        let all_load_cols = load_meta.columns.clone().unwrap_or_default();
        let proj_load_cols = vec![
            Arc::clone(&all_load_cols[0]),
            Arc::clone(&all_load_cols[4]),
            Arc::clone(&all_load_cols[5]),
        ];
        let mut load_r = ClusterServerInfoRetriever::new(
            Arc::clone(&load_meta),
            proj_load_cols,
            ClusterTableExtractor::default(),
            SERVER_INFO_TYPE_LOAD,
            true,
            topo.clone(),
            Some(Arc::clone(&store) as Arc<dyn Storage>),
        );
        let load_rows = load_r.retrieve(Some(&sc_load)).await.unwrap();
        assert_eq!(load_rows.len(), 2);
        assert_eq!(load_rows[0][0].get_string(), b"tidb");
        assert_eq!(load_rows[0][1].get_string(), b"load1");
        assert_eq!(load_rows[0][2].get_string(), b"0.50");
        assert_eq!(load_rows[1][0].get_string(), b"pd");
        assert_eq!(load_rows[1][1].get_string(), b"used");
        assert_eq!(load_rows[1][2].get_string(), b"1024");
        assert_eq!(sc_load.warning_count(), 2);
        assert!(load_r.retrieve(Some(&sc_load)).await.unwrap().is_empty());

        // 3. CLUSTER_LOG: SkipRequest beats 1227, 1227 without PROCESS, missing start/end/filter errors.
        let mut log_skip_ex = ClusterLogTableExtractor::default();
        log_skip_ex.skip_request = true;
        let mut log_skip = ClusterLogRetriever::new(
            Arc::clone(&log_meta),
            log_meta.columns.clone().unwrap_or_default(),
            log_skip_ex,
            false,
            topo.clone(),
            Some(Arc::clone(&store) as Arc<dyn Storage>),
        );
        assert!(log_skip.retrieve(None).await.unwrap().is_empty());

        let mut log_no_priv = ClusterLogRetriever::new(
            Arc::clone(&log_meta),
            log_meta.columns.clone().unwrap_or_default(),
            ClusterLogTableExtractor::default(),
            false,
            topo.clone(),
            Some(Arc::clone(&store) as Arc<dyn Storage>),
        );
        assert!(
            String::from_utf8_lossy(&log_no_priv.retrieve(None).await.unwrap_err().error())
                .contains("PROCESS")
        );

        let mut log_full_ex = ClusterLogTableExtractor::default();
        log_full_ex.start_time = 1_700_000_000_000;
        log_full_ex.end_time = 1_700_000_010_000;
        let mut log_full = ClusterLogRetriever::new(
            Arc::clone(&log_meta),
            log_meta.columns.clone().unwrap_or_default(),
            log_full_ex,
            true,
            topo.clone(),
            Some(Arc::clone(&store) as Arc<dyn Storage>),
        );
        assert!(
            String::from_utf8_lossy(&log_full.retrieve(None).await.unwrap_err().error())
                .contains("denied to scan full logs")
        );

        // 4. CLUSTER_LOG: multi-node streaming merge ordered by (time ASC, typ ASC) + warnings + close().
        let sc_log = tidb_sessionctx::stmtctx::new_stmt_ctx();
        let mut log_ok_ex = ClusterLogTableExtractor::default();
        log_ok_ex.start_time = 1_700_000_000_000;
        log_ok_ex.end_time = 1_700_000_010_000;
        log_ok_ex.patterns.push(".*".to_owned());
        let mut log_r = ClusterLogRetriever::new(
            Arc::clone(&log_meta),
            log_meta.columns.clone().unwrap_or_default(),
            log_ok_ex,
            true,
            topo,
            Some(store),
        );
        let expected_local_time = |ms: i64| -> String {
            let t = gotime::unix(
                ms.div_euclid(1000),
                ms.rem_euclid(1000) * gotime::MILLISECOND,
            )
            .in_loc(&gotime::local());
            let (y, m, d) = t.date();
            let (h, min, s) = t.clock();
            format!(
                "{y:04}/{m:02}/{d:02} {h:02}:{min:02}:{s:02}.{:03}",
                ms.rem_euclid(1000)
            )
        };
        let log_rows = log_r.retrieve(Some(&sc_log)).await.unwrap();
        assert_eq!(log_rows.len(), 4);
        assert_eq!(
            log_rows[0][0].get_string(),
            expected_local_time(1_700_000_001_000).as_bytes()
        );
        assert_eq!(log_rows[0][1].get_string(), b"pd");
        assert_eq!(log_rows[0][3].get_string(), b"WARN");
        assert_eq!(log_rows[0][4].get_string(), b"pd first");
        // Tie at ts=1700000002000: "pd" < "tidb"
        assert_eq!(
            log_rows[1][0].get_string(),
            expected_local_time(1_700_000_002_000).as_bytes()
        );
        assert_eq!(log_rows[1][1].get_string(), b"pd");
        assert_eq!(log_rows[1][3].get_string(), b"DEBUG");
        assert_eq!(log_rows[1][4].get_string(), b"pd tie-before-tidb");
        assert_eq!(
            log_rows[2][0].get_string(),
            expected_local_time(1_700_000_002_000).as_bytes()
        );
        assert_eq!(log_rows[2][1].get_string(), b"tidb");
        assert_eq!(log_rows[2][3].get_string(), b"INFO");
        assert_eq!(log_rows[2][4].get_string(), b"tidb second");
        // Pulled from tidb's second stream batch (and stopped on the empty third batch)
        assert_eq!(
            log_rows[3][0].get_string(),
            expected_local_time(1_700_000_004_000).as_bytes()
        );
        assert_eq!(log_rows[3][1].get_string(), b"tidb");
        assert_eq!(log_rows[3][3].get_string(), b"ERROR");
        assert_eq!(log_rows[3][4].get_string(), b"tidb fourth");
        // Fixed non-UTC zone check (independent of host TZ):
        // 1_700_000_001_740 ms = 2023-11-14 22:13:21.740 UTC = 2023-11-15 07:13:21.740 Asia/Tokyo (+09:00).
        let tokyo = gotime::fixed_zone("Asia/Tokyo", 9 * 3600);
        assert_eq!(
            format_cluster_log_time_in(1_700_000_001_740, &tokyo),
            "2023/11/15 07:13:21.740"
        );
        // Unknown protobuf LogLevel prints the decimal value (Go `Level.String()`).
        assert_eq!(log_level_to_upper_str(0), "UNKNOWN");
        assert_eq!(log_level_to_upper_str(99), "99");
        // Warnings: tikv 10.0.0.4 missing status_addr + tikv 10.0.0.3 broken stream.
        assert_eq!(sc_log.warning_count(), 2);
        assert!(log_r.get_runtime_stats().is_none());
        log_r.close().unwrap();
        assert!(log_r.retrieve(Some(&sc_log)).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn d1213_closeout_build_mem_table_routes_slow_query_to_d142_and_metrics_to_d1215() {
        use tidb_parser::model::CIStr;
        let mut sctx = crate::adapter::tests::MockSession::new(1);
        for table_name in [TableSlowQuery, "slow_query"] {
            let table = TableInfo {
                name: CIStr::new(table_name),
                ..Default::default()
            };
            let plan = PhysicalMemTable {
                sp: tidb_planner::core::util::PhysicalSchemaProducer::default(),
                db_name: CIStr::new("INFORMATION_SCHEMA"),
                table: Arc::new(table),
                columns: Vec::new(),
                extractor: None,
                query_time_range: Default::default(),
            };
            assert!(
                build_mem_table(&mut sctx, &plan).await.is_ok(),
                "{table_name} must build SlowQueryRetriever in D14.2 O-3b"
            );
        }
        for table_name in [ClusterTableSlowLog, "cluster_slow_query"] {
            let table = TableInfo {
                name: CIStr::new(table_name),
                ..Default::default()
            };
            let plan = PhysicalMemTable {
                sp: tidb_planner::core::util::PhysicalSchemaProducer::default(),
                db_name: CIStr::new("INFORMATION_SCHEMA"),
                table: Arc::new(table),
                columns: Vec::new(),
                extractor: None,
                query_time_range: Default::default(),
            };
            // Reaches SlowQuerySessionInput::from_session (which asks MockSession for an
            // instance_addr), no longer stopping at any `blocked-by:*` boundary.
            if let Err(err) = build_mem_table(&mut sctx, &plan).await {
                assert_eq!(
                    tidb_base::blocked::blocked_by(&err),
                    None,
                    "{table_name} must not be blocked in D14.2 O-3b: {err}"
                );
            }
        }
        for table_name in [
            "INSPECTION_RULES",
            "INSPECTION_SUMMARY",
            "INSPECTION_RESULT",
        ] {
            let table = TableInfo {
                name: CIStr::new(table_name),
                ..Default::default()
            };
            let plan = PhysicalMemTable {
                sp: tidb_planner::core::util::PhysicalSchemaProducer::default(),
                db_name: CIStr::new("INFORMATION_SCHEMA"),
                table: Arc::new(table),
                columns: Vec::new(),
                extractor: None,
                query_time_range: Default::default(),
            };
            assert!(
                build_mem_table(&mut sctx, &plan).await.is_ok(),
                "{table_name} must not be blocked in D12.15 P5"
            );
        }

        // D10.11: after removing the `allow_mem_table` allowlist in `PlanBuilder.buildMemTable`,
        // any synthetic/unknown memory table returns an explicit error at executor build time
        // rather than panicking or silently returning empty rows.
        let unknown_plan = PhysicalMemTable {
            sp: tidb_planner::core::util::PhysicalSchemaProducer::default(),
            db_name: CIStr::new("INFORMATION_SCHEMA"),
            table: Arc::new(TableInfo {
                name: CIStr::new("__SYNTHETIC_UNKNOWN_MEMTABLE"),
                ..Default::default()
            }),
            columns: Vec::new(),
            extractor: None,
            query_time_range: Default::default(),
        };
        let err = match build_mem_table(&mut sctx, &unknown_plan).await {
            Ok(_) => panic!("unknown memory table must error"),
            Err(e) => e,
        };
        assert!(
            err.to_string()
                .contains("unknown memory table INFORMATION_SCHEMA.__SYNTHETIC_UNKNOWN_MEMTABLE"),
            "unexpected error for unknown memory table: {err}"
        );
    }
}
