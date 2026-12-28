//! go-file: pkg/infoschema/tables.go
//!
//! The definitions of all 93 `INFORMATION_SCHEMA` memory/cluster tables in Go TiDB v8.5.8
//! (block D06.6) and the virtual table types (`createInfoSchemaTable`, `infoschemaTable`,
//! `DummyVirtualTable`), plus `SysVarHiddenForSem` and `GetDataFromSessionVariables`.

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::{Arc, LazyLock};

use tidb_base::Error;
use tidb_base::mysql;
use tidb_kv::key::Key;
use tidb_model::{AnyValue, ColumnInfo, IndexColumn, IndexInfo, StatePublic, TableInfo};
use tidb_parser::gocharset;
use tidb_parser::model::CIStr;
use tidb_parser::types::{FieldType, UnspecifiedLength};

use crate::autoid::{Allocators, AutoRandomRangeBitsDefault, InformationSchemaDBID};
use crate::builder::Factory;
use crate::metadef::{InformationSchemaName, is_mem_or_sys_db};
use crate::table::{
    CachedTable, ClusterTable, ColumnRef, IndexRef, PartitionedTable, PhysicalTable, Table,
    TableRef, Type, VirtualTable, column,
};

/// TableSchemata is the string constant of infoschema table.
pub const TableSchemata: &str = "SCHEMATA";
/// TableTables is the string constant of infoschema table.
pub const TableTables: &str = "TABLES";
/// TableColumns is the string constant of infoschema table.
pub const TableColumns: &str = "COLUMNS";
/// TableStatistics is the string constant of infoschema table.
pub const TableStatistics: &str = "STATISTICS";
/// TablePartitions is the string constant of infoschema table.
pub const TablePartitions: &str = "PARTITIONS";
/// TableKeyColumn is the string constant of KEY_COLUMN_USAGE.
pub const TableKeyColumn: &str = "KEY_COLUMN_USAGE";
/// TableReferConst is the string constant of REFERENTIAL_CONSTRAINTS.
pub const TableReferConst: &str = "REFERENTIAL_CONSTRAINTS";
/// TableTiDBIndexes is the string constant of infoschema table.
pub const TableTiDBIndexes: &str = "TIDB_INDEXES";
/// TableCharacterSets is the string constant of infoschema charactersets memory table.
pub const TableCharacterSets: &str = "CHARACTER_SETS";
/// TableCollations is the string constant of infoschema collations memory table.
pub const TableCollations: &str = "COLLATIONS";
/// TableProfiling is the string constant of infoschema profiling memory table.
pub const TableProfiling: &str = "PROFILING";
/// TableEngines is the string constant of infoschema engines memory table.
pub const TableEngines: &str = "ENGINES";
/// TableCollationCharacterSetApplicability is the string constant of infoschema memory table.
pub const TableCollationCharacterSetApplicability: &str = "COLLATION_CHARACTER_SET_APPLICABILITY";
/// TableVariablesInfo is the string constant of variables_info table.
pub const TableVariablesInfo: &str = "VARIABLES_INFO";
/// TableKeywords is the list of keywords.
pub const TableKeywords: &str = "KEYWORDS";
/// TableConstraints is the string constant of TABLE_CONSTRAINTS.
pub const TableConstraints: &str = "TABLE_CONSTRAINTS";
/// TableViews is the string constant of infoschema views table.
pub const TableViews: &str = "VIEWS";
/// TableDDLJobs is the string constant of DDL job table.
pub const TableDDLJobs: &str = "DDL_JOBS";
/// TableSequences is the string constant of all sequences created by user.
pub const TableSequences: &str = "SEQUENCES";
/// TablePlacementPolicies is the string constant of placement policies table.
pub const TablePlacementPolicies: &str = "PLACEMENT_POLICIES";
/// TableCheckConstraints is the list of CHECK constraints.
pub const TableCheckConstraints: &str = "CHECK_CONSTRAINTS";
/// TableTiDBCheckConstraints is the list of CHECK constraints, with non-standard TiDB extensions.
pub const TableTiDBCheckConstraints: &str = "TIDB_CHECK_CONSTRAINTS";
/// TableUserPrivileges is the string constant of infoschema user privilege table.
pub const TableUserPrivileges: &str = "USER_PRIVILEGES";
/// TableSchemaPrivileges provides information about schema privileges.
pub const TableSchemaPrivileges: &str = "SCHEMA_PRIVILEGES";
/// TableTablePrivileges provides information about table privileges.
pub const TableTablePrivileges: &str = "TABLE_PRIVILEGES";
/// TableColumnPrivileges provides information about column privileges.
pub const TableColumnPrivileges: &str = "COLUMN_PRIVILEGES";
/// TableUserAttributes is the string constant of user_attributes view.
pub const TableUserAttributes: &str = "USER_ATTRIBUTES";
/// TableClientErrorsSummaryGlobal is the string constant of client errors summary global table.
pub const TableClientErrorsSummaryGlobal: &str = "CLIENT_ERRORS_SUMMARY_GLOBAL";
/// TableClientErrorsSummaryByUser is the string constant of client errors summary by user table.
pub const TableClientErrorsSummaryByUser: &str = "CLIENT_ERRORS_SUMMARY_BY_USER";
/// TableClientErrorsSummaryByHost is the string constant of client errors summary by host table.
pub const TableClientErrorsSummaryByHost: &str = "CLIENT_ERRORS_SUMMARY_BY_HOST";
/// TableTiDBHotRegions is the string constant of infoschema table.
pub const TableTiDBHotRegions: &str = "TIDB_HOT_REGIONS";
/// TableTiDBHotRegionsHistory is the string constant of infoschema table.
pub const TableTiDBHotRegionsHistory: &str = "TIDB_HOT_REGIONS_HISTORY";
/// TableTiKVStoreStatus is the string constant of infoschema table.
pub const TableTiKVStoreStatus: &str = "TIKV_STORE_STATUS";
/// TableAnalyzeStatus is the string constant of Analyze Status.
pub const TableAnalyzeStatus: &str = "ANALYZE_STATUS";
/// TableTiKVRegionStatus is the string constant of infoschema table.
pub const TableTiKVRegionStatus: &str = "TIKV_REGION_STATUS";
/// TableTiKVRegionPeers is the string constant of infoschema table.
pub const TableTiKVRegionPeers: &str = "TIKV_REGION_PEERS";
/// TableStorageStats is a table that would be used to store the stats of table storage.
pub const TableStorageStats: &str = "TABLE_STORAGE_STATS";
/// TableAttributes is the string constant of attributes table.
pub const TableAttributes: &str = "ATTRIBUTES";
/// TableResourceGroups is the metadata of resource groups.
pub const TableResourceGroups: &str = "RESOURCE_GROUPS";
/// TableTiDBServersInfo is the string constant of TiDB server information table.
pub const TableTiDBServersInfo: &str = "TIDB_SERVERS_INFO";
/// TableMetricTables is a table that contains all metrics table definition.
pub const TableMetricTables: &str = "METRICS_TABLES";
/// TableMetricSummary is a summary table that contains all metrics.
pub const TableMetricSummary: &str = "METRICS_SUMMARY";
/// TableMetricSummaryByLabel is a metric table that contains all metrics that group by label info.
pub const TableMetricSummaryByLabel: &str = "METRICS_SUMMARY_BY_LABEL";
/// TableInspectionResult is a table that contains all inspection result.
pub const TableInspectionResult: &str = "INSPECTION_RESULT";
/// TableInspectionSummary is a summary table that aggregates the inspection data.
pub const TableInspectionSummary: &str = "INSPECTION_SUMMARY";
/// TableInspectionRules is a table that contains all inspection and summary rules.
pub const TableInspectionRules: &str = "INSPECTION_RULES";
/// TableTiFlashTables is the string constant of tiflash tables table.
pub const TableTiFlashTables: &str = "TIFLASH_TABLES";
/// TableTiFlashSegments is the string constant of tiflash segments table.
pub const TableTiFlashSegments: &str = "TIFLASH_SEGMENTS";
/// TableTiFlashIndexes is the string constant of tiflash indexes table.
pub const TableTiFlashIndexes: &str = "TIFLASH_INDEXES";
/// TableDataLockWaits is current lock waiting status table.
pub const TableDataLockWaits: &str = "DATA_LOCK_WAITS";
/// DataLockWaitsColumnKey is the name of the KEY column of the DATA_LOCK_WAITS table.
pub const DataLockWaitsColumnKey: &str = "KEY";
/// DataLockWaitsColumnKeyInfo is the name of the KEY_INFO column of the DATA_LOCK_WAITS table.
pub const DataLockWaitsColumnKeyInfo: &str = "KEY_INFO";
/// DataLockWaitsColumnTrxID is the name of the TRX_ID column of the DATA_LOCK_WAITS table.
pub const DataLockWaitsColumnTrxID: &str = "TRX_ID";
/// DataLockWaitsColumnCurrentHoldingTrxID is the name of the CURRENT_HOLDING_TRX_ID column of the DATA_LOCK_WAITS table.
pub const DataLockWaitsColumnCurrentHoldingTrxID: &str = "CURRENT_HOLDING_TRX_ID";
/// DataLockWaitsColumnSQLDigest is the name of the SQL_DIGEST column of the DATA_LOCK_WAITS table.
pub const DataLockWaitsColumnSQLDigest: &str = "SQL_DIGEST";
/// DataLockWaitsColumnSQLDigestText is the name of the SQL_DIGEST_TEXT column of the DATA_LOCK_WAITS table.
pub const DataLockWaitsColumnSQLDigestText: &str = "SQL_DIGEST_TEXT";
/// TableRunawayWatches is the query list of runaway watch.
pub const TableRunawayWatches: &str = "RUNAWAY_WATCHES";

/// CatalogVal is the string constant of `def` (Go `infoschema.CatalogVal`).
pub const CatalogVal: &str = "def";
/// PrimaryKeyType is the string constant of PRIMARY KEY.
pub const PrimaryKeyType: &str = "PRIMARY KEY";
/// PrimaryConstraint is the string constant of PRIMARY.
pub const PrimaryConstraint: &str = "PRIMARY";
/// UniqueKeyType is the string constant of UNIQUE.
pub const UniqueKeyType: &str = "UNIQUE";
/// ForeignKeyType is the string constant of Foreign Key.
pub const ForeignKeyType: &str = "FOREIGN KEY";

/// TableClusterInfo is the string constant of cluster info memory table.
pub const TableClusterInfo: &str = "CLUSTER_INFO";
/// TableClusterConfig is the string constant of cluster configuration memory table.
pub const TableClusterConfig: &str = "CLUSTER_CONFIG";
/// TableClusterLog is the string constant of cluster log memory table.
pub const TableClusterLog: &str = "CLUSTER_LOG";
/// TableClusterLoad is the string constant of cluster load memory table.
pub const TableClusterLoad: &str = "CLUSTER_LOAD";
/// TableClusterHardware is the string constant of cluster hardware table.
pub const TableClusterHardware: &str = "CLUSTER_HARDWARE";
/// TableClusterSystemInfo is the string constant of cluster system info table.
pub const TableClusterSystemInfo: &str = "CLUSTER_SYSTEMINFO";

/// The names of the memory tables that [`crate::cluster`] maps to their cluster tables.
/// TableProcesslist is the string constant of infoschema table.
pub const TableProcesslist: &str = "PROCESSLIST";
/// TableSlowQuery is the string constant of slow query memory table.
pub const TableSlowQuery: &str = "SLOW_QUERY";
/// TableStatementsSummary is the string constant of statement summary table.
pub const TableStatementsSummary: &str = "STATEMENTS_SUMMARY";
/// TableStatementsSummaryHistory is the string constant of statements summary history table.
pub const TableStatementsSummaryHistory: &str = "STATEMENTS_SUMMARY_HISTORY";
/// TableStatementsSummaryEvicted is the string constant of statements summary evicted table.
pub const TableStatementsSummaryEvicted: &str = "STATEMENTS_SUMMARY_EVICTED";
/// TableTiDBTrx is current running transaction status table.
pub const TableTiDBTrx: &str = "TIDB_TRX";
/// TableDeadlocks is the string constant of deadlock table.
pub const TableDeadlocks: &str = "DEADLOCKS";
/// TableTrxSummary is the string constant of transaction summary table.
pub const TableTrxSummary: &str = "TRX_SUMMARY";
/// TableMemoryUsage is the memory usage status of tidb instance.
pub const TableMemoryUsage: &str = "MEMORY_USAGE";
/// TableMemoryUsageOpsHistory is the memory control operators history of tidb instance.
pub const TableMemoryUsageOpsHistory: &str = "MEMORY_USAGE_OPS_HISTORY";
/// TableTiDBIndexUsage is a table to show the usage stats of indexes in the current instance.
pub const TableTiDBIndexUsage: &str = "TIDB_INDEX_USAGE";
/// TableTiFlashReplica is the string constant of tiflash replica table.
pub const TableTiFlashReplica: &str = "TIFLASH_REPLICA";
/// TableSessionVar is the string constant of SESSION_VARIABLES.
pub const TableSessionVar: &str = "SESSION_VARIABLES";
/// MySQL-compat empty `INFORMATION_SCHEMA` table constants (`pkg/infoschema/tables.go:77-120`).
pub const tableColumnStatistics: &str = "COLUMN_STATISTICS";
/// MySQL-compat empty `INFORMATION_SCHEMA.FILES` table.
pub const tableFiles: &str = "FILES";
/// MySQL-compat empty `INFORMATION_SCHEMA.PLUGINS` table.
pub const tablePlugins: &str = "PLUGINS";
/// MySQL-compat empty `INFORMATION_SCHEMA.TRIGGERS` table.
pub const tableTriggers: &str = "TRIGGERS";
/// MySQL-compat empty `INFORMATION_SCHEMA.ROUTINES` table.
pub const tableRoutines: &str = "ROUTINES";
/// MySQL-compat empty `INFORMATION_SCHEMA.PARAMETERS` table.
pub const tableParameters: &str = "PARAMETERS";
/// MySQL-compat empty `INFORMATION_SCHEMA.EVENTS` table.
pub const tableEvents: &str = "EVENTS";
/// MySQL-compat empty `INFORMATION_SCHEMA.GLOBAL_STATUS` table.
pub const tableGlobalStatus: &str = "GLOBAL_STATUS";
/// MySQL-compat empty `INFORMATION_SCHEMA.GLOBAL_VARIABLES` table.
pub const tableGlobalVariables: &str = "GLOBAL_VARIABLES";
/// MySQL-compat empty `INFORMATION_SCHEMA.SESSION_STATUS` table.
pub const tableSessionStatus: &str = "SESSION_STATUS";
/// MySQL-compat empty `INFORMATION_SCHEMA.OPTIMIZER_TRACE` table.
pub const tableOptimizerTrace: &str = "OPTIMIZER_TRACE";
/// MySQL-compat empty `INFORMATION_SCHEMA.TABLESPACES` table.
pub const tableTableSpaces: &str = "TABLESPACES";

/// The 12 MySQL-compat `INFORMATION_SCHEMA` tables that fall through to `TableScanExec` over
/// `infoschemaTable.IterRecords` in Go TiDB v8.5.8 and always return 0 rows.
pub const EMPTY_INFORMATION_SCHEMA_TABLES: &[&str] = &[
    tableColumnStatistics,
    tableEvents,
    tableFiles,
    tableGlobalStatus,
    tableGlobalVariables,
    tableOptimizerTrace,
    tableParameters,
    tablePlugins,
    tableRoutines,
    tableSessionStatus,
    tableTableSpaces,
    tableTriggers,
];

/// Returns `true` if `name` is one of the 12 MySQL-compat empty `INFORMATION_SCHEMA` tables.
// glue: Go executorBuilder.buildMemTable fallthrough to TableScanExec/infoschemaTable.IterRecords
pub fn is_empty_information_schema_table(name: &str) -> bool {
    EMPTY_INFORMATION_SCHEMA_TABLES
        .iter()
        .any(|t| t.eq_ignore_ascii_case(name))
}

/// The IDs of the defined tables (Go `tableIDMap`).
const TABLE_ID_MAP: &[(&str, i64)] = &[
    (TableSchemata, InformationSchemaDBID + 1),
    (TableTables, InformationSchemaDBID + 2),
    (TableColumns, InformationSchemaDBID + 3),
    (tableColumnStatistics, InformationSchemaDBID + 4),
    (TableStatistics, InformationSchemaDBID + 5),
    (TableCharacterSets, InformationSchemaDBID + 6),
    (TableCollations, InformationSchemaDBID + 7),
    (tableFiles, InformationSchemaDBID + 8),
    (TableProfiling, InformationSchemaDBID + 10),
    (TablePartitions, InformationSchemaDBID + 11),
    (TableKeyColumn, InformationSchemaDBID + 12),
    (TableReferConst, InformationSchemaDBID + 13),
    (TableSessionVar, InformationSchemaDBID + 14),
    (tablePlugins, InformationSchemaDBID + 15),
    (TableConstraints, InformationSchemaDBID + 16),
    (tableTriggers, InformationSchemaDBID + 17),
    (TableUserPrivileges, InformationSchemaDBID + 18),
    (TableSchemaPrivileges, InformationSchemaDBID + 19),
    (TableTablePrivileges, InformationSchemaDBID + 20),
    (TableColumnPrivileges, InformationSchemaDBID + 21),
    (TableEngines, InformationSchemaDBID + 22),
    (TableViews, InformationSchemaDBID + 23),
    (tableRoutines, InformationSchemaDBID + 24),
    (tableParameters, InformationSchemaDBID + 25),
    (tableEvents, InformationSchemaDBID + 26),
    (tableGlobalStatus, InformationSchemaDBID + 27),
    (tableGlobalVariables, InformationSchemaDBID + 28),
    (tableSessionStatus, InformationSchemaDBID + 29),
    (tableOptimizerTrace, InformationSchemaDBID + 30),
    (tableTableSpaces, InformationSchemaDBID + 31),
    (
        TableCollationCharacterSetApplicability,
        InformationSchemaDBID + 32,
    ),
    (TableProcesslist, InformationSchemaDBID + 33),
    (TableTiDBIndexes, InformationSchemaDBID + 34),
    (TableSlowQuery, InformationSchemaDBID + 35),
    (TableTiDBHotRegions, InformationSchemaDBID + 36),
    (TableTiKVStoreStatus, InformationSchemaDBID + 37),
    (TableAnalyzeStatus, InformationSchemaDBID + 38),
    (TableTiKVRegionStatus, InformationSchemaDBID + 39),
    (TableTiKVRegionPeers, InformationSchemaDBID + 40),
    (TableTiDBServersInfo, InformationSchemaDBID + 41),
    (TableClusterInfo, InformationSchemaDBID + 42),
    (TableClusterConfig, InformationSchemaDBID + 43),
    (TableClusterLoad, InformationSchemaDBID + 44),
    (TableTiFlashReplica, InformationSchemaDBID + 45),
    (
        crate::cluster::ClusterTableSlowLog,
        InformationSchemaDBID + 46,
    ),
    (
        crate::cluster::ClusterTableProcesslist,
        InformationSchemaDBID + 47,
    ),
    (TableClusterLog, InformationSchemaDBID + 48),
    (TableClusterHardware, InformationSchemaDBID + 49),
    (TableClusterSystemInfo, InformationSchemaDBID + 50),
    (TableInspectionResult, InformationSchemaDBID + 51),
    (TableMetricSummary, InformationSchemaDBID + 52),
    (TableMetricSummaryByLabel, InformationSchemaDBID + 53),
    (TableMetricTables, InformationSchemaDBID + 54),
    (TableInspectionSummary, InformationSchemaDBID + 55),
    (TableInspectionRules, InformationSchemaDBID + 56),
    (TableDDLJobs, InformationSchemaDBID + 57),
    (TableSequences, InformationSchemaDBID + 58),
    (TableStatementsSummary, InformationSchemaDBID + 59),
    (TableStatementsSummaryHistory, InformationSchemaDBID + 60),
    (
        crate::cluster::ClusterTableStatementsSummary,
        InformationSchemaDBID + 61,
    ),
    (
        crate::cluster::ClusterTableStatementsSummaryHistory,
        InformationSchemaDBID + 62,
    ),
    (TableStorageStats, InformationSchemaDBID + 63),
    (TableTiFlashTables, InformationSchemaDBID + 64),
    (TableTiFlashSegments, InformationSchemaDBID + 65),
    (TableClientErrorsSummaryGlobal, InformationSchemaDBID + 67),
    (TableClientErrorsSummaryByUser, InformationSchemaDBID + 68),
    (TableClientErrorsSummaryByHost, InformationSchemaDBID + 69),
    (TableTiDBTrx, InformationSchemaDBID + 70),
    (
        crate::cluster::ClusterTableTiDBTrx,
        InformationSchemaDBID + 71,
    ),
    (TableDeadlocks, InformationSchemaDBID + 72),
    (
        crate::cluster::ClusterTableDeadlocks,
        InformationSchemaDBID + 73,
    ),
    (TableDataLockWaits, InformationSchemaDBID + 74),
    (TableStatementsSummaryEvicted, InformationSchemaDBID + 75),
    (
        crate::cluster::ClusterTableStatementsSummaryEvicted,
        InformationSchemaDBID + 76,
    ),
    (TableAttributes, InformationSchemaDBID + 77),
    (TableTiDBHotRegionsHistory, InformationSchemaDBID + 78),
    (TablePlacementPolicies, InformationSchemaDBID + 79),
    (TableTrxSummary, InformationSchemaDBID + 80),
    (
        crate::cluster::ClusterTableTrxSummary,
        InformationSchemaDBID + 81,
    ),
    (TableVariablesInfo, InformationSchemaDBID + 82),
    (TableUserAttributes, InformationSchemaDBID + 83),
    (TableMemoryUsage, InformationSchemaDBID + 84),
    (TableMemoryUsageOpsHistory, InformationSchemaDBID + 85),
    (
        crate::cluster::ClusterTableMemoryUsage,
        InformationSchemaDBID + 86,
    ),
    (
        crate::cluster::ClusterTableMemoryUsageOpsHistory,
        InformationSchemaDBID + 87,
    ),
    (TableResourceGroups, InformationSchemaDBID + 88),
    (TableRunawayWatches, InformationSchemaDBID + 89),
    (TableCheckConstraints, InformationSchemaDBID + 90),
    (TableTiDBCheckConstraints, InformationSchemaDBID + 91),
    (TableKeywords, InformationSchemaDBID + 92),
    (TableTiDBIndexUsage, InformationSchemaDBID + 93),
    (
        crate::cluster::ClusterTableTiDBIndexUsage,
        InformationSchemaDBID + 94,
    ),
    (TableTiFlashIndexes, InformationSchemaDBID + 95),
];

/// The ID of the memory table `name` (Go `tableIDMap[name]`).
// glue: Go map lookup tableIDMap[name]
pub(crate) fn table_id(name: &str) -> Option<i64> {
    TABLE_ID_MAP
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, id)| *id)
}

/// columnInfo represents the basic column information of all kinds of INFORMATION_SCHEMA tables
#[derive(Clone, Debug, Default)]
#[allow(non_camel_case_types)]
pub struct columnInfo {
    /// name of column
    pub name: &'static str,
    /// tp is column type
    pub tp: u8,
    /// represent size of bytes of the column
    pub size: isize,
    /// represent decimal length of the column
    pub decimal: isize,
    /// flag represent NotNull, Unsigned, PriKey flags etc.
    pub flag: usize,
    /// deflt is default value
    pub deflt: AnyValue,
    /// comment for the column
    pub comment: &'static str,
    /// enumElems represent all possible literal string values of an enum column
    pub enum_elems: Option<Vec<&'static str>>,
}

/// A `columnInfo{name, tp, size}` literal (the other fields zero).
// glue: Go composite literal columnInfo{name: .., tp: .., size: ..}
fn col(name: &'static str, tp: u8, size: isize) -> columnInfo {
    columnInfo {
        name,
        tp,
        size,
        ..columnInfo::default()
    }
}

/// `tableClusterInfoCols`.
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn table_cluster_info_cols() -> Vec<columnInfo> {
    vec![
        col("TYPE", mysql::TypeVarchar, 64),
        col("INSTANCE", mysql::TypeVarchar, 64),
        col("STATUS_ADDRESS", mysql::TypeVarchar, 64),
        col("VERSION", mysql::TypeVarchar, 64),
        col("GIT_HASH", mysql::TypeVarchar, 64),
        col("START_TIME", mysql::TypeDatetime, 19),
        col("UPTIME", mysql::TypeVarchar, 32),
        columnInfo {
            comment: "invalid if the configuration item `enable-global-kill` is set to FALSE",
            ..col("SERVER_ID", mysql::TypeLonglong, 21)
        },
    ]
}

/// `tableClusterConfigCols`.
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn table_cluster_config_cols() -> Vec<columnInfo> {
    vec![
        col("TYPE", mysql::TypeVarchar, 64),
        col("INSTANCE", mysql::TypeVarchar, 64),
        col("KEY", mysql::TypeVarchar, 256),
        col("VALUE", mysql::TypeLongBlob, UnspecifiedLength),
    ]
}

/// `tableClusterLogCols`.
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn table_cluster_log_cols() -> Vec<columnInfo> {
    vec![
        col("TIME", mysql::TypeVarchar, 32),
        col("TYPE", mysql::TypeVarchar, 64),
        col("INSTANCE", mysql::TypeVarchar, 64),
        col("LEVEL", mysql::TypeVarchar, 8),
        col("MESSAGE", mysql::TypeLongBlob, UnspecifiedLength),
    ]
}

/// `tableClusterLoadCols`.
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn table_cluster_load_cols() -> Vec<columnInfo> {
    vec![
        col("TYPE", mysql::TypeVarchar, 64),
        col("INSTANCE", mysql::TypeVarchar, 64),
        col("DEVICE_TYPE", mysql::TypeVarchar, 64),
        col("DEVICE_NAME", mysql::TypeVarchar, 64),
        col("NAME", mysql::TypeVarchar, 256),
        col("VALUE", mysql::TypeVarchar, 128),
    ]
}

/// `tableClusterHardwareCols`.
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn table_cluster_hardware_cols() -> Vec<columnInfo> {
    vec![
        col("TYPE", mysql::TypeVarchar, 64),
        col("INSTANCE", mysql::TypeVarchar, 64),
        col("DEVICE_TYPE", mysql::TypeVarchar, 64),
        col("DEVICE_NAME", mysql::TypeVarchar, 64),
        col("NAME", mysql::TypeVarchar, 256),
        col("VALUE", mysql::TypeVarchar, 128),
    ]
}

/// `tableClusterSystemInfoCols`.
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn table_cluster_system_info_cols() -> Vec<columnInfo> {
    vec![
        col("TYPE", mysql::TypeVarchar, 64),
        col("INSTANCE", mysql::TypeVarchar, 64),
        col("SYSTEM_TYPE", mysql::TypeVarchar, 64),
        col("SYSTEM_NAME", mysql::TypeVarchar, 64),
        col("NAME", mysql::TypeVarchar, 256),
        col("VALUE", mysql::TypeVarchar, 128),
    ]
}

/// `tableStatementsSummaryCols` (the names are `pkg/util/stmtsummary`'s column constants).
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn table_statements_summary_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "Begin time of this summary",
            ..col("SUMMARY_BEGIN_TIME", mysql::TypeTimestamp, 26)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "End time of this summary",
            ..col("SUMMARY_END_TIME", mysql::TypeTimestamp, 26)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "Statement type",
            ..col("STMT_TYPE", mysql::TypeVarchar, 64)
        },
        columnInfo {
            comment: "Current schema",
            ..col("SCHEMA_NAME", mysql::TypeVarchar, 64)
        },
        col("DIGEST", mysql::TypeVarchar, 64),
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "Normalized statement",
            ..col("DIGEST_TEXT", mysql::TypeBlob, UnspecifiedLength)
        },
        columnInfo {
            comment: "Involved tables",
            ..col("TABLE_NAMES", mysql::TypeBlob, UnspecifiedLength)
        },
        columnInfo {
            comment: "Used indices",
            ..col("INDEX_NAMES", mysql::TypeBlob, UnspecifiedLength)
        },
        columnInfo {
            comment: "Sampled user who executed these statements",
            ..col("SAMPLE_USER", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Count of executions",
            ..col("EXEC_COUNT", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Sum of errors",
            ..col("SUM_ERRORS", mysql::TypeLong, 11)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Sum of warnings",
            ..col("SUM_WARNINGS", mysql::TypeLong, 11)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Sum latency of these statements",
            ..col("SUM_LATENCY", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max latency of these statements",
            ..col("MAX_LATENCY", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Min latency of these statements",
            ..col("MIN_LATENCY", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average latency of these statements",
            ..col("AVG_LATENCY", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average latency of parsing",
            ..col("AVG_PARSE_LATENCY", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max latency of parsing",
            ..col("MAX_PARSE_LATENCY", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average latency of compiling",
            ..col("AVG_COMPILE_LATENCY", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max latency of compiling",
            ..col("MAX_COMPILE_LATENCY", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Total number of CopTasks",
            ..col("SUM_COP_TASK_NUM", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max processing time of CopTasks",
            ..col("MAX_COP_PROCESS_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            comment: "Address of the CopTask with max processing time",
            ..col("MAX_COP_PROCESS_ADDRESS", mysql::TypeVarchar, 256)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max waiting time of CopTasks",
            ..col("MAX_COP_WAIT_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            comment: "Address of the CopTask with max waiting time",
            ..col("MAX_COP_WAIT_ADDRESS", mysql::TypeVarchar, 256)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average processing time in TiKV",
            ..col("AVG_PROCESS_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max processing time in TiKV",
            ..col("MAX_PROCESS_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average waiting time in TiKV",
            ..col("AVG_WAIT_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max waiting time in TiKV",
            ..col("MAX_WAIT_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average waiting time before retry",
            ..col("AVG_BACKOFF_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max waiting time before retry",
            ..col("MAX_BACKOFF_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average number of scanned keys",
            ..col("AVG_TOTAL_KEYS", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max number of scanned keys",
            ..col("MAX_TOTAL_KEYS", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average number of processed keys",
            ..col("AVG_PROCESSED_KEYS", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max number of processed keys",
            ..col("MAX_PROCESSED_KEYS", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average number of rocksdb delete skipped count",
            ..col("AVG_ROCKSDB_DELETE_SKIPPED_COUNT", mysql::TypeDouble, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max number of rocksdb delete skipped count",
            ..col("MAX_ROCKSDB_DELETE_SKIPPED_COUNT", mysql::TypeLong, 11)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average number of rocksdb key skipped count",
            ..col("AVG_ROCKSDB_KEY_SKIPPED_COUNT", mysql::TypeDouble, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max number of rocksdb key skipped count",
            ..col("MAX_ROCKSDB_KEY_SKIPPED_COUNT", mysql::TypeLong, 11)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average number of rocksdb block cache hit count",
            ..col("AVG_ROCKSDB_BLOCK_CACHE_HIT_COUNT", mysql::TypeDouble, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max number of rocksdb block cache hit count",
            ..col("MAX_ROCKSDB_BLOCK_CACHE_HIT_COUNT", mysql::TypeLong, 11)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average number of rocksdb block read count",
            ..col("AVG_ROCKSDB_BLOCK_READ_COUNT", mysql::TypeDouble, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max number of rocksdb block read count",
            ..col("MAX_ROCKSDB_BLOCK_READ_COUNT", mysql::TypeLong, 11)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average number of rocksdb block read byte",
            ..col("AVG_ROCKSDB_BLOCK_READ_BYTE", mysql::TypeDouble, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max number of rocksdb block read byte",
            ..col("MAX_ROCKSDB_BLOCK_READ_BYTE", mysql::TypeLong, 11)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average time of prewrite phase",
            ..col("AVG_PREWRITE_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max time of prewrite phase",
            ..col("MAX_PREWRITE_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average time of commit phase",
            ..col("AVG_COMMIT_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max time of commit phase",
            ..col("MAX_COMMIT_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average time of getting commit_ts",
            ..col("AVG_GET_COMMIT_TS_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max time of getting commit_ts",
            ..col("MAX_GET_COMMIT_TS_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average time before retry during commit phase",
            ..col("AVG_COMMIT_BACKOFF_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max time before retry during commit phase",
            ..col("MAX_COMMIT_BACKOFF_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average time for resolving locks",
            ..col("AVG_RESOLVE_LOCK_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max time for resolving locks",
            ..col("MAX_RESOLVE_LOCK_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average waiting time of local transaction",
            ..col("AVG_LOCAL_LATCH_WAIT_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max waiting time of local transaction",
            ..col("MAX_LOCAL_LATCH_WAIT_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average count of written keys",
            ..col("AVG_WRITE_KEYS", mysql::TypeDouble, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max count of written keys",
            ..col("MAX_WRITE_KEYS", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average amount of written bytes",
            ..col("AVG_WRITE_SIZE", mysql::TypeDouble, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max amount of written bytes",
            ..col("MAX_WRITE_SIZE", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average number of involved regions in prewrite phase",
            ..col("AVG_PREWRITE_REGIONS", mysql::TypeDouble, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max number of involved regions in prewrite phase",
            ..col("MAX_PREWRITE_REGIONS", mysql::TypeLong, 11)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average number of transaction retries",
            ..col("AVG_TXN_RETRY", mysql::TypeDouble, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max number of transaction retries",
            ..col("MAX_TXN_RETRY", mysql::TypeLong, 11)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Sum number of execution retries in pessimistic transactions",
            ..col("SUM_EXEC_RETRY", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Sum time of execution retries in pessimistic transactions",
            ..col("SUM_EXEC_RETRY_TIME", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Sum of retries",
            ..col("SUM_BACKOFF_TIMES", mysql::TypeLonglong, 20)
        },
        columnInfo {
            comment: "Types of errors and the number of retries for each type",
            ..col("BACKOFF_TYPES", mysql::TypeVarchar, 1024)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average memory(byte) used",
            ..col("AVG_MEM", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max memory(byte) used",
            ..col("MAX_MEM", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average disk space(byte) used",
            ..col("AVG_DISK", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max disk space(byte) used",
            ..col("MAX_DISK", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average time of TiKV used",
            ..col("AVG_KV_TIME", mysql::TypeLonglong, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average time of PD used",
            ..col("AVG_PD_TIME", mysql::TypeLonglong, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average time of Backoff used",
            ..col("AVG_BACKOFF_TOTAL_TIME", mysql::TypeLonglong, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average time of write sql resp used",
            ..col("AVG_WRITE_SQL_RESP_TIME", mysql::TypeLonglong, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average cpu time tidb used",
            ..col("AVG_TIDB_CPU_TIME", mysql::TypeLonglong, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average cpu time tikv used",
            ..col("AVG_TIKV_CPU_TIME", mysql::TypeLonglong, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "Max count of sql result rows",
            ..col("MAX_RESULT_ROWS", mysql::TypeLonglong, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "Min count of sql result rows",
            ..col("MIN_RESULT_ROWS", mysql::TypeLonglong, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "Average count of sql result rows",
            ..col("AVG_RESULT_ROWS", mysql::TypeLonglong, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "Whether prepared",
            ..col("PREPARED", mysql::TypeTiny, 1)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average number of rows affected",
            ..col("AVG_AFFECTED_ROWS", mysql::TypeDouble, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "The time these statements are seen for the first time",
            ..col("FIRST_SEEN", mysql::TypeTimestamp, 26)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "The time these statements are seen for the last time",
            ..col("LAST_SEEN", mysql::TypeTimestamp, 26)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "Whether the last statement hit plan cache",
            ..col("PLAN_IN_CACHE", mysql::TypeTiny, 1)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "The number of times these statements hit plan cache",
            ..col("PLAN_CACHE_HITS", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "Whether the last statement is matched with the hints in the binding",
            ..col("PLAN_IN_BINDING", mysql::TypeTiny, 1)
        },
        columnInfo {
            comment: "Sampled original statement",
            ..col("QUERY_SAMPLE_TEXT", mysql::TypeBlob, UnspecifiedLength)
        },
        columnInfo {
            comment: "The previous statement before commit",
            ..col("PREV_SAMPLE_TEXT", mysql::TypeBlob, UnspecifiedLength)
        },
        columnInfo {
            comment: "Digest of its execution plan",
            ..col("PLAN_DIGEST", mysql::TypeVarchar, 64)
        },
        columnInfo {
            comment: "Sampled execution plan",
            ..col("PLAN", mysql::TypeBlob, UnspecifiedLength)
        },
        columnInfo {
            comment: "Sampled binary plan",
            ..col("BINARY_PLAN", mysql::TypeBlob, UnspecifiedLength)
        },
        columnInfo {
            comment: "Sampled charset",
            ..col("CHARSET", mysql::TypeVarchar, 64)
        },
        columnInfo {
            comment: "Sampled collation",
            ..col("COLLATION", mysql::TypeVarchar, 64)
        },
        columnInfo {
            comment: "Sampled plan hint",
            ..col("PLAN_HINT", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max read request-unit cost of these statements",
            ..col("MAX_REQUEST_UNIT_READ", mysql::TypeDouble, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average read request-unit cost of these statements",
            ..col("AVG_REQUEST_UNIT_READ", mysql::TypeDouble, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max write request-unit cost of these statements",
            ..col("MAX_REQUEST_UNIT_WRITE", mysql::TypeDouble, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Average write request-unit cost of these statements",
            ..col("AVG_REQUEST_UNIT_WRITE", mysql::TypeDouble, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max time of waiting for available request-units",
            ..col("MAX_QUEUED_RC_TIME", mysql::TypeLonglong, 22)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Max time of waiting for available request-units",
            ..col("AVG_QUEUED_RC_TIME", mysql::TypeLonglong, 22)
        },
        columnInfo {
            comment: "Bind resource group name",
            ..col("RESOURCE_GROUP", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "The number of times that these statements are not supported by the plan cache",
            ..col("PLAN_CACHE_UNQUALIFIED", mysql::TypeLonglong, 20)
        },
        columnInfo {
            comment: "The last reason why the statement is not supported by the plan cache",
            ..col(
                "PLAN_CACHE_UNQUALIFIED_LAST_REASON",
                mysql::TypeBlob,
                UnspecifiedLength,
            )
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "Whether the last statement read data from TiKV",
            ..col("STORAGE_KV", mysql::TypeTiny, 1)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "Whether the last statement read data from TiFlash",
            ..col("STORAGE_MPP", mysql::TypeTiny, 1)
        },
    ]
}

/// `tableDeadlocksCols` (the names are `pkg/util/deadlockhistory`'s column constants).
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn table_deadlocks_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "The ID to distinguish different deadlock events",
            ..col("DEADLOCK_ID", mysql::TypeLonglong, 21)
        },
        columnInfo {
            decimal: 6,
            comment: "The physical time when the deadlock occurs",
            ..col("OCCUR_TIME", mysql::TypeTimestamp, 26)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "Whether the deadlock is retryable. Retryable deadlocks are usually not reported to the client",
            ..col("RETRYABLE", mysql::TypeTiny, 1)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "The transaction ID (start ts) of the transaction that's trying to acquire the lock",
            ..col("TRY_LOCK_TRX_ID", mysql::TypeLonglong, 21)
        },
        columnInfo {
            comment: "The digest of the SQL that's being blocked",
            ..col("CURRENT_SQL_DIGEST", mysql::TypeVarchar, 64)
        },
        columnInfo {
            comment: "The normalized SQL that's being blocked",
            ..col(
                "CURRENT_SQL_DIGEST_TEXT",
                mysql::TypeBlob,
                UnspecifiedLength,
            )
        },
        columnInfo {
            comment: "The key on which a transaction is waiting for another",
            ..col("KEY", mysql::TypeBlob, UnspecifiedLength)
        },
        columnInfo {
            comment: "Information of the key",
            ..col("KEY_INFO", mysql::TypeBlob, UnspecifiedLength)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "The transaction ID (start ts) of the transaction that's currently holding the lock",
            ..col("TRX_HOLDING_LOCK", mysql::TypeLonglong, 21)
        },
    ]
}

/// `schemataCols` (`pkg/infoschema/tables.go:433-440`).
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn schemata_cols() -> Vec<columnInfo> {
    vec![
        col("CATALOG_NAME", mysql::TypeVarchar, 512),
        col("SCHEMA_NAME", mysql::TypeVarchar, 64),
        col("DEFAULT_CHARACTER_SET_NAME", mysql::TypeVarchar, 64),
        col("DEFAULT_COLLATION_NAME", mysql::TypeVarchar, 32),
        col("SQL_PATH", mysql::TypeVarchar, 512),
        col("TIDB_PLACEMENT_POLICY_NAME", mysql::TypeVarchar, 64),
    ]
}

/// `tablesCols` (`pkg/infoschema/tables.go:442-470`, 27 columns incl. `TIDB_TABLE_MODE` and `TIDB_AFFINITY`).
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn tables_cols() -> Vec<columnInfo> {
    vec![
        col("TABLE_CATALOG", mysql::TypeVarchar, 512),
        col("TABLE_SCHEMA", mysql::TypeVarchar, 64),
        col("TABLE_NAME", mysql::TypeVarchar, 64),
        col("TABLE_TYPE", mysql::TypeVarchar, 64),
        col("ENGINE", mysql::TypeVarchar, 64),
        col("VERSION", mysql::TypeLonglong, 21),
        col("ROW_FORMAT", mysql::TypeVarchar, 10),
        col("TABLE_ROWS", mysql::TypeLonglong, 21),
        col("AVG_ROW_LENGTH", mysql::TypeLonglong, 21),
        col("DATA_LENGTH", mysql::TypeLonglong, 21),
        col("MAX_DATA_LENGTH", mysql::TypeLonglong, 21),
        col("INDEX_LENGTH", mysql::TypeLonglong, 21),
        col("DATA_FREE", mysql::TypeLonglong, 21),
        col("AUTO_INCREMENT", mysql::TypeLonglong, 21),
        col("CREATE_TIME", mysql::TypeDatetime, 19),
        col("UPDATE_TIME", mysql::TypeDatetime, 19),
        col("CHECK_TIME", mysql::TypeDatetime, 19),
        columnInfo {
            deflt: AnyValue::Value(tidb_base::gostd::json::Value::String(
                mysql::DefaultCollationName.to_owned(),
            )),
            ..col("TABLE_COLLATION", mysql::TypeVarchar, 32)
        },
        col("CHECKSUM", mysql::TypeLonglong, 21),
        col("CREATE_OPTIONS", mysql::TypeVarchar, 255),
        col("TABLE_COMMENT", mysql::TypeVarchar, 2048),
        col("TIDB_TABLE_ID", mysql::TypeLonglong, 21),
        col("TIDB_ROW_ID_SHARDING_INFO", mysql::TypeVarchar, 255),
        col("TIDB_PK_TYPE", mysql::TypeVarchar, 64),
        col("TIDB_PLACEMENT_POLICY_NAME", mysql::TypeVarchar, 64),
        col("TIDB_TABLE_MODE", mysql::TypeVarchar, 16),
        col("TIDB_AFFINITY", mysql::TypeVarchar, 128),
    ]
}

/// `columnsCols` (`pkg/infoschema/tables.go:473-495`, 21 columns).
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn columns_cols() -> Vec<columnInfo> {
    vec![
        col("TABLE_CATALOG", mysql::TypeVarchar, 512),
        col("TABLE_SCHEMA", mysql::TypeVarchar, 64),
        col("TABLE_NAME", mysql::TypeVarchar, 64),
        col("COLUMN_NAME", mysql::TypeVarchar, 64),
        col("ORDINAL_POSITION", mysql::TypeLonglong, 21),
        col("COLUMN_DEFAULT", mysql::TypeBlob, 196606),
        col("IS_NULLABLE", mysql::TypeVarchar, 3),
        col("DATA_TYPE", mysql::TypeVarchar, 64),
        col("CHARACTER_MAXIMUM_LENGTH", mysql::TypeLonglong, 21),
        col("CHARACTER_OCTET_LENGTH", mysql::TypeLonglong, 21),
        col("NUMERIC_PRECISION", mysql::TypeLonglong, 21),
        col("NUMERIC_SCALE", mysql::TypeLonglong, 21),
        col("DATETIME_PRECISION", mysql::TypeLonglong, 21),
        col("CHARACTER_SET_NAME", mysql::TypeVarchar, 32),
        col("COLLATION_NAME", mysql::TypeVarchar, 32),
        col("COLUMN_TYPE", mysql::TypeBlob, 196606),
        col("COLUMN_KEY", mysql::TypeVarchar, 3),
        col("EXTRA", mysql::TypeVarchar, 45),
        col("PRIVILEGES", mysql::TypeVarchar, 80),
        col("COLUMN_COMMENT", mysql::TypeVarchar, 1024),
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("GENERATION_EXPRESSION", mysql::TypeBlob, 589779)
        },
    ]
}

/// `statisticsCols` (`pkg/infoschema/tables.go:504-523`, 18 columns).
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn statistics_cols() -> Vec<columnInfo> {
    vec![
        col("TABLE_CATALOG", mysql::TypeVarchar, 512),
        col("TABLE_SCHEMA", mysql::TypeVarchar, 64),
        col("TABLE_NAME", mysql::TypeVarchar, 64),
        col("NON_UNIQUE", mysql::TypeVarchar, 1),
        col("INDEX_SCHEMA", mysql::TypeVarchar, 64),
        col("INDEX_NAME", mysql::TypeVarchar, 64),
        col("SEQ_IN_INDEX", mysql::TypeLonglong, 2),
        col("COLUMN_NAME", mysql::TypeVarchar, 21),
        col("COLLATION", mysql::TypeVarchar, 1),
        col("CARDINALITY", mysql::TypeLonglong, 21),
        col("SUB_PART", mysql::TypeLonglong, 3),
        col("PACKED", mysql::TypeVarchar, 10),
        col("NULLABLE", mysql::TypeVarchar, 3),
        col("INDEX_TYPE", mysql::TypeVarchar, 16),
        col("COMMENT", mysql::TypeVarchar, 16),
        col("INDEX_COMMENT", mysql::TypeVarchar, 1024),
        col("IS_VISIBLE", mysql::TypeVarchar, 3),
        col("Expression", mysql::TypeVarchar, 64),
    ]
}

/// `keyColumnUsageCols` (`pkg/infoschema/tables.go:563-576`, 12 columns).
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn key_column_usage_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CONSTRAINT_CATALOG", mysql::TypeVarchar, 512)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CONSTRAINT_SCHEMA", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CONSTRAINT_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TABLE_CATALOG", mysql::TypeVarchar, 512)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TABLE_SCHEMA", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TABLE_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("COLUMN_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("ORDINAL_POSITION", mysql::TypeLonglong, 10)
        },
        col("POSITION_IN_UNIQUE_CONSTRAINT", mysql::TypeLonglong, 10),
        col("REFERENCED_TABLE_SCHEMA", mysql::TypeVarchar, 64),
        col("REFERENCED_TABLE_NAME", mysql::TypeVarchar, 64),
        col("REFERENCED_COLUMN_NAME", mysql::TypeVarchar, 64),
    ]
}

/// `referConstCols` (`pkg/infoschema/tables.go:579-591`, 11 columns).
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn refer_const_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CONSTRAINT_CATALOG", mysql::TypeVarchar, 512)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CONSTRAINT_SCHEMA", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CONSTRAINT_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("UNIQUE_CONSTRAINT_CATALOG", mysql::TypeVarchar, 512)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("UNIQUE_CONSTRAINT_SCHEMA", mysql::TypeVarchar, 64)
        },
        col("UNIQUE_CONSTRAINT_NAME", mysql::TypeVarchar, 64),
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("MATCH_OPTION", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("UPDATE_RULE", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("DELETE_RULE", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TABLE_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("REFERENCED_TABLE_NAME", mysql::TypeVarchar, 64)
        },
    ]
}

/// `partitionsCols` (`pkg/infoschema/tables.go:615-644`, 28 columns).
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn partitions_cols() -> Vec<columnInfo> {
    vec![
        col("TABLE_CATALOG", mysql::TypeVarchar, 512),
        col("TABLE_SCHEMA", mysql::TypeVarchar, 64),
        col("TABLE_NAME", mysql::TypeVarchar, 64),
        col("PARTITION_NAME", mysql::TypeVarchar, 64),
        col("SUBPARTITION_NAME", mysql::TypeVarchar, 64),
        col("PARTITION_ORDINAL_POSITION", mysql::TypeLonglong, 21),
        col("SUBPARTITION_ORDINAL_POSITION", mysql::TypeLonglong, 21),
        col("PARTITION_METHOD", mysql::TypeVarchar, 18),
        col("SUBPARTITION_METHOD", mysql::TypeVarchar, 12),
        col(
            "PARTITION_EXPRESSION",
            mysql::TypeLongBlob,
            UnspecifiedLength,
        ),
        col(
            "SUBPARTITION_EXPRESSION",
            mysql::TypeLongBlob,
            UnspecifiedLength,
        ),
        col(
            "PARTITION_DESCRIPTION",
            mysql::TypeLongBlob,
            UnspecifiedLength,
        ),
        col("TABLE_ROWS", mysql::TypeLonglong, 21),
        col("AVG_ROW_LENGTH", mysql::TypeLonglong, 21),
        col("DATA_LENGTH", mysql::TypeLonglong, 21),
        col("MAX_DATA_LENGTH", mysql::TypeLonglong, 21),
        col("INDEX_LENGTH", mysql::TypeLonglong, 21),
        col("DATA_FREE", mysql::TypeLonglong, 21),
        col("CREATE_TIME", mysql::TypeDatetime, 0),
        col("UPDATE_TIME", mysql::TypeDatetime, 0),
        col("CHECK_TIME", mysql::TypeDatetime, 0),
        col("CHECKSUM", mysql::TypeLonglong, 21),
        col("PARTITION_COMMENT", mysql::TypeVarchar, 80),
        col("NODEGROUP", mysql::TypeVarchar, 12),
        col("TABLESPACE_NAME", mysql::TypeVarchar, 64),
        col("TIDB_PARTITION_ID", mysql::TypeLonglong, 21),
        col("TIDB_PLACEMENT_POLICY_NAME", mysql::TypeVarchar, 64),
        col("TIDB_AFFINITY", mysql::TypeVarchar, 128),
    ]
}

/// `slowQueryCols` (`pkg/infoschema/tables.go:892-977`, 84 columns).
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn slow_query_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            decimal: 6,
            flag: mysql::PriKeyFlag | mysql::NotNullFlag | mysql::BinaryFlag,
            ..col("Time", mysql::TypeTimestamp, 26)
        },
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("Txn_start_ts", mysql::TypeLonglong, 20)
        },
        col("User", mysql::TypeVarchar, 64),
        col("Host", mysql::TypeVarchar, 64),
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("Conn_ID", mysql::TypeLonglong, 20)
        },
        col("Session_alias", mysql::TypeVarchar, 64),
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("Exec_retry_count", mysql::TypeLonglong, 20)
        },
        col("Exec_retry_time", mysql::TypeDouble, 22),
        col("Query_time", mysql::TypeDouble, 22),
        col("Parse_time", mysql::TypeDouble, 22),
        col("Compile_time", mysql::TypeDouble, 22),
        col("Rewrite_time", mysql::TypeDouble, 22),
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("Preproc_subqueries", mysql::TypeLonglong, 20)
        },
        col("Preproc_subqueries_time", mysql::TypeDouble, 22),
        col("Optimize_time", mysql::TypeDouble, 22),
        col("Wait_TS", mysql::TypeDouble, 22),
        col("Prewrite_time", mysql::TypeDouble, 22),
        col("Wait_prewrite_binlog_time", mysql::TypeDouble, 22),
        col("Commit_time", mysql::TypeDouble, 22),
        col("Get_commit_ts_time", mysql::TypeDouble, 22),
        col("Commit_backoff_time", mysql::TypeDouble, 22),
        col("Backoff_types", mysql::TypeVarchar, 64),
        col("Resolve_lock_time", mysql::TypeDouble, 22),
        col("Local_latch_wait_time", mysql::TypeDouble, 22),
        col("Write_keys", mysql::TypeLonglong, 22),
        col("Write_size", mysql::TypeLonglong, 22),
        col("Prewrite_region", mysql::TypeLonglong, 22),
        col("Txn_retry", mysql::TypeLonglong, 22),
        col("Cop_time", mysql::TypeDouble, 22),
        col("Process_time", mysql::TypeDouble, 22),
        col("Wait_time", mysql::TypeDouble, 22),
        col("Backoff_time", mysql::TypeDouble, 22),
        col("LockKeys_time", mysql::TypeDouble, 22),
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("Request_count", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("Total_keys", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("Process_keys", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("Rocksdb_delete_skipped_count", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("Rocksdb_key_skipped_count", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("Rocksdb_block_cache_hit_count", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("Rocksdb_block_read_count", mysql::TypeLonglong, 20)
        },
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("Rocksdb_block_read_byte", mysql::TypeLonglong, 20)
        },
        col("DB", mysql::TypeVarchar, 64),
        col("Index_names", mysql::TypeVarchar, 100),
        col("Is_internal", mysql::TypeTiny, 1),
        col("Digest", mysql::TypeVarchar, 64),
        col("Stats", mysql::TypeVarchar, 512),
        col("Cop_proc_avg", mysql::TypeDouble, 22),
        col("Cop_proc_p90", mysql::TypeDouble, 22),
        col("Cop_proc_max", mysql::TypeDouble, 22),
        col("Cop_proc_addr", mysql::TypeVarchar, 64),
        col("Cop_wait_avg", mysql::TypeDouble, 22),
        col("Cop_wait_p90", mysql::TypeDouble, 22),
        col("Cop_wait_max", mysql::TypeDouble, 22),
        col("Cop_wait_addr", mysql::TypeVarchar, 64),
        col("Mem_max", mysql::TypeLonglong, 20),
        col("Disk_max", mysql::TypeLonglong, 20),
        col("KV_total", mysql::TypeDouble, 22),
        col("PD_total", mysql::TypeDouble, 22),
        col("Backoff_total", mysql::TypeDouble, 22),
        col("Write_sql_response_total", mysql::TypeDouble, 22),
        col("Result_rows", mysql::TypeLonglong, 22),
        col("Warnings", mysql::TypeLongBlob, UnspecifiedLength),
        col("Backoff_Detail", mysql::TypeVarchar, 4096),
        col("Prepared", mysql::TypeTiny, 1),
        col("Succ", mysql::TypeTiny, 1),
        col("IsExplicitTxn", mysql::TypeTiny, 1),
        col("IsWriteCacheTable", mysql::TypeTiny, 1),
        col("Plan_from_cache", mysql::TypeTiny, 1),
        col("Plan_from_binding", mysql::TypeTiny, 1),
        col("Has_more_results", mysql::TypeTiny, 1),
        col("Resource_group", mysql::TypeVarchar, 64),
        col("Request_unit_read", mysql::TypeDouble, 22),
        col("Request_unit_write", mysql::TypeDouble, 22),
        col("Time_queued_by_rc", mysql::TypeDouble, 22),
        col("Tidb_cpu_time", mysql::TypeDouble, 22),
        col("Tikv_cpu_time", mysql::TypeDouble, 22),
        col("Storage_from_kv", mysql::TypeTiny, 1),
        col("Storage_from_mpp", mysql::TypeTiny, 1),
        col("Plan", mysql::TypeLongBlob, UnspecifiedLength),
        col("Plan_digest", mysql::TypeVarchar, 128),
        col("Binary_plan", mysql::TypeLongBlob, UnspecifiedLength),
        col("Prev_stmt", mysql::TypeLongBlob, UnspecifiedLength),
        col("Session_connect_attrs", mysql::TypeJSON, UnspecifiedLength),
        col("Query", mysql::TypeLongBlob, UnspecifiedLength),
    ]
}

/// `tableTableTiFlashReplicaCols` (`pkg/infoschema/tables.go:1209-1217`, 7 columns).
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn table_tiflash_replica_cols() -> Vec<columnInfo> {
    vec![
        col("TABLE_SCHEMA", mysql::TypeVarchar, 64),
        col("TABLE_NAME", mysql::TypeVarchar, 64),
        col("TABLE_ID", mysql::TypeLonglong, 21),
        col("REPLICA_COUNT", mysql::TypeLonglong, 21),
        col("LOCATION_LABELS", mysql::TypeVarchar, 64),
        col("AVAILABLE", mysql::TypeTiny, 1),
        col("PROGRESS", mysql::TypeDouble, 22),
    ]
}

/// `tableTiDBIndexesCols` (`pkg/infoschema/tables.go:875-890`, 14 columns incl. `PREDICATE`).
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn table_tidb_indexes_cols() -> Vec<columnInfo> {
    vec![
        col("TABLE_SCHEMA", mysql::TypeVarchar, 64),
        col("TABLE_NAME", mysql::TypeVarchar, 64),
        col("NON_UNIQUE", mysql::TypeLonglong, 21),
        col("KEY_NAME", mysql::TypeVarchar, 64),
        col("SEQ_IN_INDEX", mysql::TypeLonglong, 21),
        col("COLUMN_NAME", mysql::TypeVarchar, 64),
        col("SUB_PART", mysql::TypeLonglong, 21),
        col("INDEX_COMMENT", mysql::TypeVarchar, 1024),
        col("Expression", mysql::TypeVarchar, 64),
        col("INDEX_ID", mysql::TypeLonglong, 21),
        col("IS_VISIBLE", mysql::TypeVarchar, 64),
        col("CLUSTERED", mysql::TypeVarchar, 64),
        col("IS_GLOBAL", mysql::TypeLonglong, 21),
        col("PREDICATE", mysql::TypeVarchar, 1024),
    ]
}

/// GetShardingInfo returns a nil or string value representing the sharding information of the table.
/// `None` indicates sharding info is not suitable (e.g. view or system/memory DB).
// go: GetShardingInfo L1
pub fn get_sharding_info(db_info: &CIStr, table_info: Option<&TableInfo>) -> Option<String> {
    let table_info = table_info?;
    if table_info.is_view() || is_mem_or_sys_db(&db_info.l) {
        return None;
    }
    let mut sharding_info = "NOT_SHARDED".to_owned();
    if table_info.contains_auto_random_bits() {
        sharding_info = format!("PK_AUTO_RANDOM_BITS={}", table_info.auto_random_bits);
        let range_bits = table_info.auto_random_range_bits;
        if range_bits != 0 && range_bits != AutoRandomRangeBitsDefault as u64 {
            sharding_info = format!("{sharding_info}, RANGE BITS={range_bits}");
        }
    } else if table_info.shard_row_id_bits > 0 {
        sharding_info = format!("SHARD_BITS={}", table_info.shard_row_id_bits);
    } else if table_info.pk_is_handle {
        sharding_info = "NOT_SHARDED(PK_IS_HANDLE)".to_owned();
    }
    Some(sharding_info)
}

/// `profilingCols` (`pkg/infoschema/tables.go:525-544`).
// glue: Go slice literal profilingCols
fn profiling_cols() -> Vec<columnInfo> {
    vec![
        col("QUERY_ID", mysql::TypeLong, 20),
        col("SEQ", mysql::TypeLong, 20),
        col("STATE", mysql::TypeVarchar, 30),
        col("DURATION", mysql::TypeNewDecimal, 9),
        col("CPU_USER", mysql::TypeNewDecimal, 9),
        col("CPU_SYSTEM", mysql::TypeNewDecimal, 9),
        col("CONTEXT_VOLUNTARY", mysql::TypeLong, 20),
        col("CONTEXT_INVOLUNTARY", mysql::TypeLong, 20),
        col("BLOCK_OPS_IN", mysql::TypeLong, 20),
        col("BLOCK_OPS_OUT", mysql::TypeLong, 20),
        col("MESSAGES_SENT", mysql::TypeLong, 20),
        col("MESSAGES_RECEIVED", mysql::TypeLong, 20),
        col("PAGE_FAULTS_MAJOR", mysql::TypeLong, 20),
        col("PAGE_FAULTS_MINOR", mysql::TypeLong, 20),
        col("SWAPS", mysql::TypeLong, 20),
        col("SOURCE_FUNCTION", mysql::TypeVarchar, 30),
        col("SOURCE_FILE", mysql::TypeVarchar, 20),
        col("SOURCE_LINE", mysql::TypeLong, 20),
    ]
}

/// `charsetCols` (`pkg/infoschema/tables.go:546-551`).
// glue: Go slice literal charsetCols
fn charset_cols() -> Vec<columnInfo> {
    vec![
        col("CHARACTER_SET_NAME", mysql::TypeVarchar, 32),
        col("DEFAULT_COLLATE_NAME", mysql::TypeVarchar, 32),
        col("DESCRIPTION", mysql::TypeVarchar, 60),
        col("MAXLEN", mysql::TypeLonglong, 3),
    ]
}

/// `collationsCols` (`pkg/infoschema/tables.go:553-561`).
// glue: Go slice literal collationsCols
fn collations_cols() -> Vec<columnInfo> {
    vec![
        col("COLLATION_NAME", mysql::TypeVarchar, 32),
        col("CHARACTER_SET_NAME", mysql::TypeVarchar, 32),
        col("ID", mysql::TypeLonglong, 11),
        col("IS_DEFAULT", mysql::TypeVarchar, 3),
        col("IS_COMPILED", mysql::TypeVarchar, 3),
        col("SORTLEN", mysql::TypeLonglong, 3),
        col("PAD_ATTRIBUTE", mysql::TypeVarchar, 9),
    ]
}

/// `tableEnginesCols` (`pkg/infoschema/tables.go:714-721`).
// glue: Go slice literal tableEnginesCols
fn table_engines_cols() -> Vec<columnInfo> {
    vec![
        col("ENGINE", mysql::TypeVarchar, 64),
        col("SUPPORT", mysql::TypeVarchar, 8),
        col("COMMENT", mysql::TypeVarchar, 80),
        col("TRANSACTIONS", mysql::TypeVarchar, 3),
        col("XA", mysql::TypeVarchar, 3),
        col("SAVEPOINTS", mysql::TypeVarchar, 3),
    ]
}

/// `tableCollationCharacterSetApplicabilityCols` (`pkg/infoschema/tables.go:850-853`).
// glue: Go slice literal tableCollationCharacterSetApplicabilityCols
fn table_collation_character_set_applicability_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("COLLATION_NAME", mysql::TypeVarchar, 32)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CHARACTER_SET_NAME", mysql::TypeVarchar, 32)
        },
    ]
}

/// `tableVariablesInfoCols` (`pkg/infoschema/tables.go:1648-1657`).
// glue: Go slice literal tableVariablesInfoCols
fn table_variables_info_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("VARIABLE_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("VARIABLE_SCOPE", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("DEFAULT_VALUE", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CURRENT_VALUE", mysql::TypeVarchar, 64)
        },
        col("MIN_VALUE", mysql::TypeLonglong, 21),
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("MAX_VALUE", mysql::TypeLonglong, 21)
        },
        col("POSSIBLE_VALUES", mysql::TypeVarchar, 256),
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("IS_NOOP", mysql::TypeVarchar, 64)
        },
    ]
}

/// `tableConstraintsCols` (`pkg/infoschema/tables.go:646-653`).
// glue: Go slice literal tableConstraintsCols
fn table_constraints_cols() -> Vec<columnInfo> {
    vec![
        col("CONSTRAINT_CATALOG", mysql::TypeVarchar, 512),
        col("CONSTRAINT_SCHEMA", mysql::TypeVarchar, 64),
        col("CONSTRAINT_NAME", mysql::TypeVarchar, 64),
        col("TABLE_SCHEMA", mysql::TypeVarchar, 64),
        col("TABLE_NAME", mysql::TypeVarchar, 64),
        col("CONSTRAINT_TYPE", mysql::TypeVarchar, 64),
    ]
}

/// `tableViewsCols` (`pkg/infoschema/tables.go:723-734`).
// glue: Go slice literal tableViewsCols
fn table_views_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TABLE_CATALOG", mysql::TypeVarchar, 512)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TABLE_SCHEMA", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TABLE_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("VIEW_DEFINITION", mysql::TypeLongBlob, 0)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CHECK_OPTION", mysql::TypeVarchar, 8)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("IS_UPDATABLE", mysql::TypeVarchar, 3)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("DEFINER", mysql::TypeVarchar, 77)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("SECURITY_TYPE", mysql::TypeVarchar, 7)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CHARACTER_SET_CLIENT", mysql::TypeVarchar, 32)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("COLLATION_CONNECTION", mysql::TypeVarchar, 32)
        },
    ]
}

/// `tableSequencesCols` (`pkg/infoschema/tables.go:1295-1307`).
// glue: Go slice literal tableSequencesCols
fn table_sequences_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TABLE_CATALOG", mysql::TypeVarchar, 512)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("SEQUENCE_SCHEMA", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("SEQUENCE_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CACHE", mysql::TypeTiny, 0)
        },
        col("CACHE_VALUE", mysql::TypeLonglong, 21),
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CYCLE", mysql::TypeTiny, 0)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("INCREMENT", mysql::TypeLonglong, 21)
        },
        col("MAX_VALUE", mysql::TypeLonglong, 21),
        col("MIN_VALUE", mysql::TypeLonglong, 21),
        col("START", mysql::TypeLonglong, 21),
        col("COMMENT", mysql::TypeVarchar, 64),
    ]
}

/// `tablePlacementPoliciesCols` (`pkg/infoschema/tables.go:1633-1646`).
// glue: Go slice literal tablePlacementPoliciesCols
fn table_placement_policies_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("POLICY_ID", mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CATALOG_NAME", mysql::TypeVarchar, 512)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("POLICY_NAME", mysql::TypeVarchar, 64)
        },
        col("PRIMARY_REGION", mysql::TypeVarchar, 1024),
        col("REGIONS", mysql::TypeVarchar, 1024),
        col("CONSTRAINTS", mysql::TypeVarchar, 1024),
        col("LEADER_CONSTRAINTS", mysql::TypeVarchar, 1024),
        col("FOLLOWER_CONSTRAINTS", mysql::TypeVarchar, 1024),
        col("LEARNER_CONSTRAINTS", mysql::TypeVarchar, 1024),
        col("SCHEDULE", mysql::TypeVarchar, 20),
        col("FOLLOWERS", mysql::TypeLonglong, 21),
        col("LEARNERS", mysql::TypeLonglong, 21),
    ]
}

/// `tableCheckConstraintsCols` (`pkg/infoschema/tables.go:1716-1721`).
// glue: Go slice literal tableCheckConstraintsCols
fn table_check_constraints_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CONSTRAINT_CATALOG", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CONSTRAINT_SCHEMA", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CONSTRAINT_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CHECK_CLAUSE", mysql::TypeLongBlob, UnspecifiedLength)
        },
    ]
}

/// `tableTiDBCheckConstraintsCols` (`pkg/infoschema/tables.go:1724-1731`).
// glue: Go slice literal tableTiDBCheckConstraintsCols
fn table_tidb_check_constraints_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CONSTRAINT_CATALOG", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CONSTRAINT_SCHEMA", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CONSTRAINT_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CHECK_CLAUSE", mysql::TypeLongBlob, UnspecifiedLength)
        },
        col("TABLE_NAME", mysql::TypeVarchar, 64),
        col("TABLE_ID", mysql::TypeLonglong, 21),
    ]
}

/// `tableKeywords` (`pkg/infoschema/tables.go:1733-1736`).
// glue: Go slice literal tableKeywords
fn table_keywords_cols() -> Vec<columnInfo> {
    vec![
        col("WORD", mysql::TypeVarchar, 128),
        col("RESERVED", mysql::TypeLong, 11),
    ]
}

/// `tableUserPrivilegesCols` (`pkg/infoschema/tables.go:680-685`, 4 columns).
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn table_user_privileges_cols() -> Vec<columnInfo> {
    vec![
        col("GRANTEE", mysql::TypeVarchar, 81),
        col("TABLE_CATALOG", mysql::TypeVarchar, 512),
        col("PRIVILEGE_TYPE", mysql::TypeVarchar, 64),
        col("IS_GRANTABLE", mysql::TypeVarchar, 3),
    ]
}

/// `tableSchemaPrivilegesCols` (`pkg/infoschema/tables.go:687-693`, 5 columns).
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn table_schema_privileges_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("GRANTEE", mysql::TypeVarchar, 81)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TABLE_CATALOG", mysql::TypeVarchar, 512)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TABLE_SCHEMA", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("PRIVILEGE_TYPE", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("IS_GRANTABLE", mysql::TypeVarchar, 3)
        },
    ]
}

/// `tableTablePrivilegesCols` (`pkg/infoschema/tables.go:695-702`, 6 columns).
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn table_table_privileges_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("GRANTEE", mysql::TypeVarchar, 81)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TABLE_CATALOG", mysql::TypeVarchar, 512)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TABLE_SCHEMA", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TABLE_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("PRIVILEGE_TYPE", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("IS_GRANTABLE", mysql::TypeVarchar, 3)
        },
    ]
}

/// `tableColumnPrivilegesCols` (`pkg/infoschema/tables.go:704-712`, 7 columns).
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn table_column_privileges_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("GRANTEE", mysql::TypeVarchar, 81)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TABLE_CATALOG", mysql::TypeVarchar, 512)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TABLE_SCHEMA", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TABLE_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("COLUMN_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("PRIVILEGE_TYPE", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("IS_GRANTABLE", mysql::TypeVarchar, 3)
        },
    ]
}

/// `tableUserAttributesCols` (`pkg/infoschema/tables.go:1659-1663`, 3 columns).
// glue: Go package-level columnInfo slice (pkg/infoschema/tables.go)
fn table_user_attributes_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("USER", mysql::TypeVarchar, 32)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("HOST", mysql::TypeVarchar, 255)
        },
        col("ATTRIBUTE", mysql::TypeLongBlob, UnspecifiedLength),
    ]
}

/// `tableProcesslistCols` (`pkg/infoschema/tables.go:855-873`, 17 columns).
// glue: Go package-level var tableProcesslistCols (pkg/infoschema/tables.go)
fn table_processlist_cols() -> Vec<columnInfo> {
    let def_zero = || AnyValue::Value(tidb_base::gostd::json::Value::Int(0));
    let def_empty = || AnyValue::Value(tidb_base::gostd::json::Value::String(String::new()));
    vec![
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            deflt: def_zero(),
            ..col("ID", mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_empty(),
            ..col("USER", mysql::TypeVarchar, 16)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_empty(),
            ..col("HOST", mysql::TypeVarchar, 64)
        },
        col("DB", mysql::TypeVarchar, 64),
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_empty(),
            ..col("COMMAND", mysql::TypeVarchar, 16)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_zero(),
            ..col("TIME", mysql::TypeLong, 7)
        },
        col("STATE", mysql::TypeVarchar, 7),
        col("INFO", mysql::TypeLongBlob, UnspecifiedLength),
        columnInfo {
            deflt: def_empty(),
            ..col("DIGEST", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("MEM", mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("DISK", mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_empty(),
            ..col("TxnStart", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_empty(),
            ..col("RESOURCE_GROUP", mysql::TypeVarchar, 32)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_empty(),
            ..col("SESSION_ALIAS", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("ROWS_AFFECTED", mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_zero(),
            ..col("TIDB_CPU", mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_zero(),
            ..col("TIKV_CPU", mysql::TypeLonglong, 21)
        },
    ]
}

/// `tableStatementsSummaryEvictedCols` (`pkg/infoschema/tables.go:1615-1619`, 3 columns).
// glue: Go package-level var tableStatementsSummaryEvictedCols (pkg/infoschema/tables.go)
fn table_statements_summary_evicted_cols() -> Vec<columnInfo> {
    vec![
        col("BEGIN_TIME", mysql::TypeTimestamp, 26),
        col("END_TIME", mysql::TypeTimestamp, 26),
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("EVICTED_COUNT", mysql::TypeLonglong, 21)
        },
    ]
}

/// `tableClientErrorsSummaryGlobalCols` (`pkg/infoschema/tables.go:1548-1555`, 6 columns).
// glue: Go package-level var tableClientErrorsSummaryGlobalCols (pkg/infoschema/tables.go)
fn table_client_errors_summary_global_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("ERROR_NUMBER", mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("ERROR_MESSAGE", mysql::TypeVarchar, 1024)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("ERROR_COUNT", mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("WARNING_COUNT", mysql::TypeLonglong, 21)
        },
        col("FIRST_SEEN", mysql::TypeTimestamp, 26),
        col("LAST_SEEN", mysql::TypeTimestamp, 26),
    ]
}

/// `tableClientErrorsSummaryByUserCols` (`pkg/infoschema/tables.go:1557-1565`, 7 columns).
// glue: Go package-level var tableClientErrorsSummaryByUserCols (pkg/infoschema/tables.go)
fn table_client_errors_summary_by_user_cols() -> Vec<columnInfo> {
    let mut cols = vec![columnInfo {
        flag: mysql::NotNullFlag,
        ..col("USER", mysql::TypeVarchar, 64)
    }];
    cols.extend(table_client_errors_summary_global_cols());
    cols
}

/// `tableClientErrorsSummaryByHostCols` (`pkg/infoschema/tables.go:1567-1575`, 7 columns).
// glue: Go package-level var tableClientErrorsSummaryByHostCols (pkg/infoschema/tables.go)
fn table_client_errors_summary_by_host_cols() -> Vec<columnInfo> {
    let mut cols = vec![columnInfo {
        flag: mysql::NotNullFlag,
        ..col("HOST", mysql::TypeVarchar, 255)
    }];
    cols.extend(table_client_errors_summary_global_cols());
    cols
}

/// `tableMemoryUsageCols` (`pkg/infoschema/tables.go:1665-1677`, 11 columns).
// glue: Go package-level var tableMemoryUsageCols (pkg/infoschema/tables.go)
fn table_memory_usage_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("MEMORY_TOTAL", mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("MEMORY_LIMIT", mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("MEMORY_CURRENT", mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("MEMORY_MAX_USED", mysql::TypeLonglong, 21)
        },
        col("CURRENT_OPS", mysql::TypeVarchar, 50),
        col("SESSION_KILL_LAST", mysql::TypeDatetime, 0),
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("SESSION_KILL_TOTAL", mysql::TypeLonglong, 21)
        },
        col("GC_LAST", mysql::TypeDatetime, 0),
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("GC_TOTAL", mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("DISK_USAGE", mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("QUERY_FORCE_DISK", mysql::TypeLonglong, 21)
        },
    ]
}

/// `tableMemoryUsageOpsHistoryCols` (`pkg/infoschema/tables.go:1679-1692`, 12 columns).
// glue: Go package-level var tableMemoryUsageOpsHistoryCols (pkg/infoschema/tables.go)
fn table_memory_usage_ops_history_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TIME", mysql::TypeDatetime, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("OPS", mysql::TypeVarchar, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("MEMORY_LIMIT", mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("MEMORY_CURRENT", mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("PROCESSID", mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("MEM", mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("DISK", mysql::TypeLonglong, 21)
        },
        col("CLIENT", mysql::TypeVarchar, 64),
        col("DB", mysql::TypeVarchar, 64),
        col("USER", mysql::TypeVarchar, 16),
        col("SQL_DIGEST", mysql::TypeVarchar, 64),
        col("SQL_TEXT", mysql::TypeVarchar, 256),
    ]
}

/// `tableTiDBTrxCols` (`pkg/infoschema/tables.go:1577-1592`, 14 columns).
// glue: Go package-level var tableTiDBTrxCols (pkg/infoschema/tables.go)
fn table_tidb_trx_cols() -> Vec<columnInfo> {
    use tidb_sessionctx::txninfo;
    vec![
        columnInfo {
            flag: mysql::PriKeyFlag | mysql::NotNullFlag | mysql::UnsignedFlag,
            ..col(txninfo::IDStr, mysql::TypeLonglong, 21)
        },
        columnInfo {
            decimal: 6,
            comment: "Start time of the transaction",
            ..col(txninfo::StartTimeStr, mysql::TypeTimestamp, 26)
        },
        columnInfo {
            comment: "Digest of the sql the transaction are currently running",
            ..col(txninfo::CurrentSQLDigestStr, mysql::TypeVarchar, 64)
        },
        columnInfo {
            comment: "The normalized sql the transaction are currently running",
            ..col(
                txninfo::CurrentSQLDigestTextStr,
                mysql::TypeBlob,
                UnspecifiedLength,
            )
        },
        columnInfo {
            enum_elems: Some(txninfo::TxnRunningStateStrs.to_vec()),
            comment: "Current running state of the transaction",
            ..col(txninfo::StateStr, mysql::TypeEnum, 16)
        },
        columnInfo {
            decimal: 6,
            comment: "Current lock waiting's start time",
            ..col(txninfo::WaitingStartTimeStr, mysql::TypeTimestamp, 26)
        },
        columnInfo {
            comment: "How many entries are in MemDB",
            ..col(txninfo::MemBufferKeysStr, mysql::TypeLonglong, 21)
        },
        columnInfo {
            comment: "MemDB used memory",
            ..col(txninfo::MemBufferBytesStr, mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::UnsignedFlag,
            comment: "Which session this transaction belongs to",
            ..col(txninfo::SessionIDStr, mysql::TypeLonglong, 21)
        },
        columnInfo {
            comment: "The user who open this session",
            ..col(txninfo::UserStr, mysql::TypeVarchar, 16)
        },
        columnInfo {
            comment: "The schema this transaction works on",
            ..col(txninfo::DBStr, mysql::TypeVarchar, 64)
        },
        columnInfo {
            comment: "A list of the digests of SQL statements that the transaction has executed",
            ..col(
                txninfo::AllSQLDigestsStr,
                mysql::TypeBlob,
                UnspecifiedLength,
            )
        },
        columnInfo {
            comment: "A list of the table IDs that the transaction has accessed",
            ..col(
                txninfo::RelatedTableIDsStr,
                mysql::TypeBlob,
                UnspecifiedLength,
            )
        },
        columnInfo {
            comment: "Current lock waiting time",
            ..col(txninfo::WaitingTimeStr, mysql::TypeDouble, 22)
        },
    ]
}

/// `tableTrxSummaryCols` (`pkg/infoschema/tables.go:1628-1631`, 2 columns).
// glue: Go package-level var tableTrxSummaryCols (pkg/infoschema/tables.go)
fn table_trx_summary_cols() -> Vec<columnInfo> {
    use tidb_sessionctx::txninfo;
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "Digest of a transaction",
            ..col("DIGEST", mysql::TypeVarchar, 16)
        },
        columnInfo {
            comment: "A list of the digests of SQL statements that the transaction has executed",
            ..col(
                txninfo::AllSQLDigestsStr,
                mysql::TypeBlob,
                UnspecifiedLength,
            )
        },
    ]
}

/// `tableDDLJobsCols` (`pkg/infoschema/tables.go:1279-1293`, 13 columns).
// glue: Go package-level var tableDDLJobsCols (pkg/infoschema/tables.go)
fn table_ddl_jobs_cols() -> Vec<columnInfo> {
    vec![
        col("JOB_ID", mysql::TypeLonglong, 21),
        col("DB_NAME", mysql::TypeVarchar, 64),
        col("TABLE_NAME", mysql::TypeVarchar, 64),
        col("JOB_TYPE", mysql::TypeVarchar, 64),
        col("SCHEMA_STATE", mysql::TypeVarchar, 64),
        col("SCHEMA_ID", mysql::TypeLonglong, 21),
        col("TABLE_ID", mysql::TypeLonglong, 21),
        col("ROW_COUNT", mysql::TypeLonglong, 21),
        columnInfo {
            decimal: 6,
            ..col("CREATE_TIME", mysql::TypeDatetime, 26)
        },
        columnInfo {
            decimal: 6,
            ..col("START_TIME", mysql::TypeDatetime, 26)
        },
        columnInfo {
            decimal: 6,
            ..col("END_TIME", mysql::TypeDatetime, 26)
        },
        col("STATE", mysql::TypeVarchar, 64),
        col("QUERY", mysql::TypeBlob, UnspecifiedLength),
    ]
}

/// `tableRunawayWatchListCols` (`pkg/infoschema/tables.go:1703-1713`, 9 columns).
// glue: Go package-level var tableRunawayWatchListCols (pkg/infoschema/tables.go)
fn table_runaway_watches_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("ID", mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("RESOURCE_GROUP_NAME", mysql::TypeVarchar, 32)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("START_TIME", mysql::TypeVarchar, 32)
        },
        col("END_TIME", mysql::TypeVarchar, 32),
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("WATCH", mysql::TypeVarchar, 12)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("WATCH_TEXT", mysql::TypeBlob, UnspecifiedLength)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("SOURCE", mysql::TypeVarchar, 128)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("ACTION", mysql::TypeVarchar, 12)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("RULE", mysql::TypeVarchar, 128)
        },
    ]
}

/// `TableTiDBHotRegionsCols` (`pkg/infoschema/tables.go:980-991`, 10 columns).
// glue: Go package-level var TableTiDBHotRegionsCols (pkg/infoschema/tables.go)
fn table_tidb_hot_regions_cols() -> Vec<columnInfo> {
    vec![
        col("TABLE_ID", mysql::TypeLonglong, 21),
        col("INDEX_ID", mysql::TypeLonglong, 21),
        col("DB_NAME", mysql::TypeVarchar, 64),
        col("TABLE_NAME", mysql::TypeVarchar, 64),
        col("INDEX_NAME", mysql::TypeVarchar, 64),
        col("REGION_ID", mysql::TypeLonglong, 21),
        col("TYPE", mysql::TypeVarchar, 64),
        col("MAX_HOT_DEGREE", mysql::TypeLonglong, 21),
        col("REGION_COUNT", mysql::TypeLonglong, 21),
        col("FLOW_BYTES", mysql::TypeLonglong, 21),
    ]
}

/// `GetTableTiDBHotRegionsHistoryCols` (`pkg/infoschema/tables.go:994-1019`, 16 columns).
// go: GetTableTiDBHotRegionsHistoryCols L1
pub fn get_table_tidb_hot_regions_history_cols() -> Vec<columnInfo> {
    let def_zero = || AnyValue::Value(tidb_base::gostd::json::Value::Int(0));
    vec![
        columnInfo {
            decimal: 6,
            ..col("UPDATE_TIME", mysql::TypeTimestamp, 26)
        },
        col("DB_NAME", mysql::TypeVarchar, 64),
        col("TABLE_NAME", mysql::TypeVarchar, 64),
        col("TABLE_ID", mysql::TypeLonglong, 21),
        col("INDEX_NAME", mysql::TypeVarchar, 64),
        col("INDEX_ID", mysql::TypeLonglong, 21),
        col("REGION_ID", mysql::TypeLonglong, 21),
        col("STORE_ID", mysql::TypeLonglong, 21),
        col("PEER_ID", mysql::TypeLonglong, 21),
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_zero(),
            ..col("IS_LEARNER", mysql::TypeTiny, 1)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_zero(),
            ..col("IS_LEADER", mysql::TypeTiny, 1)
        },
        col("TYPE", mysql::TypeVarchar, 64),
        col("HOT_DEGREE", mysql::TypeLonglong, 21),
        col("FLOW_BYTES", mysql::TypeDouble, 22),
        col("KEY_RATE", mysql::TypeDouble, 22),
        col("QUERY_RATE", mysql::TypeDouble, 22),
    ]
}

/// `TableTiKVStoreStatusCols` (`pkg/infoschema/tables.go:1022-1042`, 19 columns).
// glue: Go package-level var TableTiKVStoreStatusCols (pkg/infoschema/tables.go)
fn table_tikv_store_status_cols() -> Vec<columnInfo> {
    vec![
        col("STORE_ID", mysql::TypeLonglong, 21),
        col("ADDRESS", mysql::TypeVarchar, 64),
        col("STORE_STATE", mysql::TypeLonglong, 21),
        col("STORE_STATE_NAME", mysql::TypeVarchar, 64),
        col("LABEL", mysql::TypeJSON, 51),
        col("VERSION", mysql::TypeVarchar, 64),
        col("CAPACITY", mysql::TypeVarchar, 64),
        col("AVAILABLE", mysql::TypeVarchar, 64),
        col("LEADER_COUNT", mysql::TypeLonglong, 21),
        col("LEADER_WEIGHT", mysql::TypeDouble, 22),
        col("LEADER_SCORE", mysql::TypeDouble, 22),
        col("LEADER_SIZE", mysql::TypeLonglong, 21),
        col("REGION_COUNT", mysql::TypeLonglong, 21),
        col("REGION_WEIGHT", mysql::TypeDouble, 22),
        col("REGION_SCORE", mysql::TypeDouble, 22),
        col("REGION_SIZE", mysql::TypeLonglong, 21),
        col("START_TS", mysql::TypeDatetime, 0),
        col("LAST_HEARTBEAT_TS", mysql::TypeDatetime, 0),
        col("UPTIME", mysql::TypeVarchar, 64),
    ]
}

/// `TableTiKVRegionStatusCols` (`pkg/infoschema/tables.go:1062-1083`, 20 columns).
// glue: Go package-level var TableTiKVRegionStatusCols (pkg/infoschema/tables.go)
fn table_tikv_region_status_cols() -> Vec<columnInfo> {
    let def_zero = || AnyValue::Value(tidb_base::gostd::json::Value::Int(0));
    vec![
        col("REGION_ID", mysql::TypeLonglong, 21),
        col("START_KEY", mysql::TypeBlob, UnspecifiedLength),
        col("END_KEY", mysql::TypeBlob, UnspecifiedLength),
        col("TABLE_ID", mysql::TypeLonglong, 21),
        col("DB_NAME", mysql::TypeVarchar, 64),
        col("TABLE_NAME", mysql::TypeVarchar, 64),
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_zero(),
            ..col("IS_INDEX", mysql::TypeTiny, 1)
        },
        col("INDEX_ID", mysql::TypeLonglong, 21),
        col("INDEX_NAME", mysql::TypeVarchar, 64),
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_zero(),
            ..col("IS_PARTITION", mysql::TypeTiny, 1)
        },
        col("PARTITION_ID", mysql::TypeLonglong, 21),
        col("PARTITION_NAME", mysql::TypeVarchar, 64),
        col("EPOCH_CONF_VER", mysql::TypeLonglong, 21),
        col("EPOCH_VERSION", mysql::TypeLonglong, 21),
        col("WRITTEN_BYTES", mysql::TypeLonglong, 21),
        col("READ_BYTES", mysql::TypeLonglong, 21),
        col("APPROXIMATE_SIZE", mysql::TypeLonglong, 21),
        col("APPROXIMATE_KEYS", mysql::TypeLonglong, 21),
        col("REPLICATIONSTATUS_STATE", mysql::TypeVarchar, 64),
        col("REPLICATIONSTATUS_STATEID", mysql::TypeLonglong, 21),
    ]
}

/// `GetTableTiKVRegionPeersCols` (`pkg/infoschema/tables.go:1086-1102`, 7 columns).
// go: GetTableTiKVRegionPeersCols L1
pub fn get_table_tikv_region_peers_cols() -> Vec<columnInfo> {
    let def_zero = || AnyValue::Value(tidb_base::gostd::json::Value::Int(0));
    vec![
        col("REGION_ID", mysql::TypeLonglong, 21),
        col("PEER_ID", mysql::TypeLonglong, 21),
        col("STORE_ID", mysql::TypeLonglong, 21),
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_zero(),
            ..col("IS_LEARNER", mysql::TypeTiny, 1)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_zero(),
            ..col("IS_LEADER", mysql::TypeTiny, 1)
        },
        columnInfo {
            deflt: def_zero(),
            ..col("STATUS", mysql::TypeVarchar, 10)
        },
        columnInfo {
            deflt: def_zero(),
            ..col("DOWN_SECONDS", mysql::TypeLonglong, 21)
        },
    ]
}

/// `tableStorageStatsCols` (`pkg/infoschema/tables.go:1420-1429`, 8 columns).
// glue: Go package-level var tableStorageStatsCols (pkg/infoschema/tables.go)
fn table_storage_stats_cols() -> Vec<columnInfo> {
    vec![
        col("TABLE_SCHEMA", mysql::TypeVarchar, 64),
        col("TABLE_NAME", mysql::TypeVarchar, 64),
        col("TABLE_ID", mysql::TypeLonglong, 21),
        col("PEER_COUNT", mysql::TypeLonglong, 21),
        columnInfo {
            comment: "The region count of single replica of the table",
            ..col("REGION_COUNT", mysql::TypeLonglong, 21)
        },
        columnInfo {
            comment: "The region count of single replica of the table",
            ..col("EMPTY_REGION_COUNT", mysql::TypeLonglong, 21)
        },
        columnInfo {
            comment: "The disk usage(MB) of single replica of the table, if the table size is empty or less than 1MB, it would show 1MB ",
            ..col("TABLE_SIZE", mysql::TypeLonglong, 21)
        },
        columnInfo {
            comment: "The count of keys of single replica of the table",
            ..col("TABLE_KEYS", mysql::TypeLonglong, 21)
        },
    ]
}

/// `tableAnalyzeStatusCols` (`pkg/infoschema/tables.go:1044-1059`, 14 columns).
// glue: Go package-level var tableAnalyzeStatusCols (pkg/infoschema/tables.go)
fn table_analyze_status_cols() -> Vec<columnInfo> {
    vec![
        col("TABLE_SCHEMA", mysql::TypeVarchar, 64),
        col("TABLE_NAME", mysql::TypeVarchar, 64),
        col("PARTITION_NAME", mysql::TypeVarchar, 64),
        col("JOB_INFO", mysql::TypeLongBlob, UnspecifiedLength),
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("PROCESSED_ROWS", mysql::TypeLonglong, 21)
        },
        col("START_TIME", mysql::TypeDatetime, 0),
        col("END_TIME", mysql::TypeDatetime, 0),
        col("STATE", mysql::TypeVarchar, 64),
        col("FAIL_REASON", mysql::TypeLongBlob, UnspecifiedLength),
        col("INSTANCE", mysql::TypeVarchar, 512),
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("PROCESS_ID", mysql::TypeLonglong, 21)
        },
        col("REMAINING_SECONDS", mysql::TypeVarchar, 512),
        columnInfo {
            decimal: 6,
            ..col("PROGRESS", mysql::TypeDouble, 22)
        },
        columnInfo {
            flag: mysql::UnsignedFlag,
            ..col("ESTIMATED_TOTAL_ROWS", mysql::TypeLonglong, 21)
        },
    ]
}

/// `tableAttributesCols` (`pkg/infoschema/tables.go:1621-1626`, 4 columns).
// glue: Go package-level var tableAttributesCols (pkg/infoschema/tables.go)
fn table_attributes_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("ID", mysql::TypeVarchar, UnspecifiedLength)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TYPE", mysql::TypeVarchar, 16)
        },
        col("ATTRIBUTES", mysql::TypeVarchar, UnspecifiedLength),
        col("RANGES", mysql::TypeBlob, UnspecifiedLength),
    ]
}

/// `tableResourceGroupsCols` (`pkg/infoschema/tables.go:1694-1701`, 6 columns).
// glue: Go package-level var tableResourceGroupsCols (pkg/infoschema/tables.go)
fn table_resource_groups_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("NAME", mysql::TypeVarchar, 32)
        },
        col("RU_PER_SEC", mysql::TypeVarchar, 21),
        col("PRIORITY", mysql::TypeVarchar, 6),
        col("BURSTABLE", mysql::TypeVarchar, 3),
        col("QUERY_LIMIT", mysql::TypeVarchar, 256),
        col("BACKGROUND", mysql::TypeVarchar, 256),
    ]
}

/// `tableTiDBServersInfoCols` (`pkg/infoschema/tables.go:1104-1113`, 8 columns).
// glue: Go package-level var tableTiDBServersInfoCols (pkg/infoschema/tables.go)
fn table_tidb_servers_info_cols() -> Vec<columnInfo> {
    vec![
        col("DDL_ID", mysql::TypeVarchar, 64),
        col("IP", mysql::TypeVarchar, 64),
        col("PORT", mysql::TypeLonglong, 21),
        col("STATUS_PORT", mysql::TypeLonglong, 21),
        col("LEASE", mysql::TypeVarchar, 64),
        col("VERSION", mysql::TypeVarchar, 64),
        col("GIT_HASH", mysql::TypeVarchar, 64),
        col("LABELS", mysql::TypeVarchar, 128),
    ]
}

// glue: Go package-level var tableInspectionResultCols (pkg/infoschema/tables.go:1219-1229; D06.6 HOLD)
fn table_inspection_result_cols() -> Vec<columnInfo> {
    vec![
        col("RULE", mysql::TypeVarchar, 64),
        col("ITEM", mysql::TypeVarchar, 64),
        col("TYPE", mysql::TypeVarchar, 64),
        col("INSTANCE", mysql::TypeVarchar, 64),
        col("STATUS_ADDRESS", mysql::TypeVarchar, 64),
        col("VALUE", mysql::TypeVarchar, 64),
        col("REFERENCE", mysql::TypeVarchar, 64),
        col("SEVERITY", mysql::TypeVarchar, 64),
        col("DETAILS", mysql::TypeVarchar, 256),
    ]
}

// glue: Go package-level var tableInspectionSummaryCols (pkg/infoschema/tables.go:1231-1241; D06.6 HOLD)
fn table_inspection_summary_cols() -> Vec<columnInfo> {
    let dbl6 = |name| columnInfo {
        name,
        tp: mysql::TypeDouble,
        size: 22,
        decimal: 6,
        ..columnInfo::default()
    };
    vec![
        col("RULE", mysql::TypeVarchar, 64),
        col("INSTANCE", mysql::TypeVarchar, 64),
        col("METRICS_NAME", mysql::TypeVarchar, 64),
        col("LABEL", mysql::TypeVarchar, 64),
        col("QUANTILE", mysql::TypeDouble, 22),
        dbl6("AVG_VALUE"),
        dbl6("MIN_VALUE"),
        dbl6("MAX_VALUE"),
        col("COMMENT", mysql::TypeVarchar, 256),
    ]
}

// glue: Go package-level var tableInspectionRulesCols (pkg/infoschema/tables.go:1243-1247; D06.6 HOLD)
fn table_inspection_rules_cols() -> Vec<columnInfo> {
    vec![
        col("NAME", mysql::TypeVarchar, 64),
        col("TYPE", mysql::TypeVarchar, 64),
        col("COMMENT", mysql::TypeVarchar, 256),
    ]
}

/// `tableMetricTablesCols` (`pkg/infoschema/tables.go:1249-1255`, 5 columns).
// glue: Go package-level var tableMetricTablesCols (pkg/infoschema/tables.go)
fn table_metric_tables_cols() -> Vec<columnInfo> {
    vec![
        col("TABLE_NAME", mysql::TypeVarchar, 64),
        col("PROMQL", mysql::TypeVarchar, 64),
        col("LABELS", mysql::TypeVarchar, 64),
        col("QUANTILE", mysql::TypeDouble, 22),
        col("COMMENT", mysql::TypeVarchar, 256),
    ]
}

// glue: Go package-level var tableMetricSummaryCols (pkg/infoschema/tables.go:1257-1265; D06.6 HOLD)
fn table_metric_summary_cols() -> Vec<columnInfo> {
    let dbl6 = |name| columnInfo {
        name,
        tp: mysql::TypeDouble,
        size: 22,
        decimal: 6,
        ..columnInfo::default()
    };
    vec![
        col("METRICS_NAME", mysql::TypeVarchar, 64),
        col("QUANTILE", mysql::TypeDouble, 22),
        dbl6("SUM_VALUE"),
        dbl6("AVG_VALUE"),
        dbl6("MIN_VALUE"),
        dbl6("MAX_VALUE"),
        col("COMMENT", mysql::TypeVarchar, 256),
    ]
}

// glue: Go package-level var tableMetricSummaryByLabelCols (pkg/infoschema/tables.go:1267-1277; D06.6 HOLD)
fn table_metric_summary_by_label_cols() -> Vec<columnInfo> {
    let dbl6 = |name| columnInfo {
        name,
        tp: mysql::TypeDouble,
        size: 22,
        decimal: 6,
        ..columnInfo::default()
    };
    vec![
        col("INSTANCE", mysql::TypeVarchar, 64),
        col("METRICS_NAME", mysql::TypeVarchar, 64),
        col("LABEL", mysql::TypeVarchar, 64),
        col("QUANTILE", mysql::TypeDouble, 22),
        dbl6("SUM_VALUE"),
        dbl6("AVG_VALUE"),
        dbl6("MIN_VALUE"),
        dbl6("MAX_VALUE"),
        col("COMMENT", mysql::TypeVarchar, 256),
    ]
}

/// Go `tableNameToColumns` after the package's `init` functions: the defined tables in Go's
/// source order (Go iterates the map in random order; any fixed order is one Go may give,
/// `tableTableTiFlashTablesCols` (`pkg/infoschema/tables.go:1431-1490`, 54 columns).
// glue: Go package-level var tableTableTiFlashTablesCols (pkg/infoschema/tables.go)
fn table_tiflash_tables_cols() -> Vec<columnInfo> {
    vec![
        col("TIDB_DATABASE", mysql::TypeVarchar, 64),
        col("TIDB_TABLE", mysql::TypeVarchar, 64),
        col("TABLE_ID", mysql::TypeLonglong, 21),
        col("IS_TOMBSTONE", mysql::TypeLonglong, 21),
        col("COLUMN_COUNT", mysql::TypeLonglong, 21),
        col("SEGMENT_COUNT", mysql::TypeLonglong, 21),
        col("TOTAL_ROWS", mysql::TypeLonglong, 21),
        col("TOTAL_SIZE", mysql::TypeLonglong, 21),
        col("TOTAL_DELETE_RANGES", mysql::TypeLonglong, 21),
        col("DELTA_RATE_ROWS", mysql::TypeDouble, 64),
        col("DELTA_RATE_SEGMENTS", mysql::TypeDouble, 64),
        col("DELTA_PLACED_RATE", mysql::TypeDouble, 64),
        col("DELTA_CACHE_SIZE", mysql::TypeLonglong, 21),
        col("DELTA_CACHE_ALLOC_SIZE", mysql::TypeLonglong, 21),
        col("DELTA_CACHE_RATE", mysql::TypeDouble, 64),
        col("DELTA_CACHE_WASTED_RATE", mysql::TypeDouble, 64),
        col("DELTA_INDEX_SIZE", mysql::TypeLonglong, 21),
        col("AVG_SEGMENT_ROWS", mysql::TypeDouble, 64),
        col("AVG_SEGMENT_SIZE", mysql::TypeDouble, 64),
        col("DELTA_COUNT", mysql::TypeLonglong, 21),
        col("TOTAL_DELTA_ROWS", mysql::TypeLonglong, 21),
        col("TOTAL_DELTA_SIZE", mysql::TypeLonglong, 21),
        col("AVG_DELTA_ROWS", mysql::TypeDouble, 64),
        col("AVG_DELTA_SIZE", mysql::TypeDouble, 64),
        col("AVG_DELTA_DELETE_RANGES", mysql::TypeDouble, 64),
        col("STABLE_COUNT", mysql::TypeLonglong, 21),
        col("TOTAL_STABLE_ROWS", mysql::TypeLonglong, 21),
        col("TOTAL_STABLE_SIZE", mysql::TypeLonglong, 21),
        col("TOTAL_STABLE_SIZE_ON_DISK", mysql::TypeLonglong, 21),
        col("AVG_STABLE_ROWS", mysql::TypeDouble, 64),
        col("AVG_STABLE_SIZE", mysql::TypeDouble, 64),
        col("TOTAL_PACK_COUNT_IN_DELTA", mysql::TypeLonglong, 21),
        col("MAX_PACK_COUNT_IN_DELTA", mysql::TypeLonglong, 21),
        col("AVG_PACK_COUNT_IN_DELTA", mysql::TypeDouble, 64),
        col("AVG_PACK_ROWS_IN_DELTA", mysql::TypeDouble, 64),
        col("AVG_PACK_SIZE_IN_DELTA", mysql::TypeDouble, 64),
        col("TOTAL_PACK_COUNT_IN_STABLE", mysql::TypeLonglong, 21),
        col("AVG_PACK_COUNT_IN_STABLE", mysql::TypeDouble, 64),
        col("AVG_PACK_ROWS_IN_STABLE", mysql::TypeDouble, 64),
        col("AVG_PACK_SIZE_IN_STABLE", mysql::TypeDouble, 64),
        col("STORAGE_STABLE_NUM_SNAPSHOTS", mysql::TypeLonglong, 21),
        col(
            "STORAGE_STABLE_OLDEST_SNAPSHOT_LIFETIME",
            mysql::TypeDouble,
            64,
        ),
        col(
            "STORAGE_STABLE_OLDEST_SNAPSHOT_THREAD_ID",
            mysql::TypeLonglong,
            21,
        ),
        col(
            "STORAGE_STABLE_OLDEST_SNAPSHOT_TRACING_ID",
            mysql::TypeVarchar,
            128,
        ),
        col("STORAGE_DELTA_NUM_SNAPSHOTS", mysql::TypeLonglong, 21),
        col(
            "STORAGE_DELTA_OLDEST_SNAPSHOT_LIFETIME",
            mysql::TypeDouble,
            64,
        ),
        col(
            "STORAGE_DELTA_OLDEST_SNAPSHOT_THREAD_ID",
            mysql::TypeLonglong,
            21,
        ),
        col(
            "STORAGE_DELTA_OLDEST_SNAPSHOT_TRACING_ID",
            mysql::TypeVarchar,
            128,
        ),
        col("STORAGE_META_NUM_SNAPSHOTS", mysql::TypeLonglong, 21),
        col(
            "STORAGE_META_OLDEST_SNAPSHOT_LIFETIME",
            mysql::TypeDouble,
            64,
        ),
        col(
            "STORAGE_META_OLDEST_SNAPSHOT_THREAD_ID",
            mysql::TypeLonglong,
            21,
        ),
        col(
            "STORAGE_META_OLDEST_SNAPSHOT_TRACING_ID",
            mysql::TypeVarchar,
            128,
        ),
        col("BACKGROUND_TASKS_LENGTH", mysql::TypeLonglong, 21),
        col("TIFLASH_INSTANCE", mysql::TypeVarchar, 64),
    ]
}

/// `tableTableTiFlashSegmentsCols` (`pkg/infoschema/tables.go:1492-1529`, 32 columns).
// glue: Go package-level var tableTableTiFlashSegmentsCols (pkg/infoschema/tables.go)
fn table_tiflash_segments_cols() -> Vec<columnInfo> {
    vec![
        col("TIDB_DATABASE", mysql::TypeVarchar, 64),
        col("TIDB_TABLE", mysql::TypeVarchar, 64),
        col("TABLE_ID", mysql::TypeLonglong, 21),
        col("IS_TOMBSTONE", mysql::TypeLonglong, 21),
        col("SEGMENT_ID", mysql::TypeLonglong, 21),
        col("RANGE", mysql::TypeVarchar, 64),
        col("EPOCH", mysql::TypeLonglong, 21),
        col("ROWS", mysql::TypeLonglong, 21),
        col("SIZE", mysql::TypeLonglong, 21),
        col("DELTA_RATE", mysql::TypeDouble, 64),
        col("DELTA_MEMTABLE_ROWS", mysql::TypeLonglong, 21),
        col("DELTA_MEMTABLE_SIZE", mysql::TypeLonglong, 21),
        col("DELTA_MEMTABLE_COLUMN_FILES", mysql::TypeLonglong, 21),
        col("DELTA_MEMTABLE_DELETE_RANGES", mysql::TypeLonglong, 21),
        col("DELTA_PERSISTED_PAGE_ID", mysql::TypeLonglong, 21),
        col("DELTA_PERSISTED_ROWS", mysql::TypeLonglong, 21),
        col("DELTA_PERSISTED_SIZE", mysql::TypeLonglong, 21),
        col("DELTA_PERSISTED_COLUMN_FILES", mysql::TypeLonglong, 21),
        col("DELTA_PERSISTED_DELETE_RANGES", mysql::TypeLonglong, 21),
        col("DELTA_CACHE_SIZE", mysql::TypeLonglong, 21),
        col("DELTA_CACHE_ALLOC_SIZE", mysql::TypeLonglong, 21),
        col("DELTA_INDEX_SIZE", mysql::TypeLonglong, 21),
        col("STABLE_PAGE_ID", mysql::TypeLonglong, 21),
        col("STABLE_ROWS", mysql::TypeLonglong, 21),
        col("STABLE_SIZE", mysql::TypeLonglong, 21),
        col("STABLE_DMFILES", mysql::TypeLonglong, 21),
        col("STABLE_DMFILES_ID_0", mysql::TypeLonglong, 21),
        col("STABLE_DMFILES_ROWS", mysql::TypeLonglong, 21),
        col("STABLE_DMFILES_SIZE", mysql::TypeLonglong, 21),
        col("STABLE_DMFILES_SIZE_ON_DISK", mysql::TypeLonglong, 21),
        col("STABLE_DMFILES_PACKS", mysql::TypeLonglong, 21),
        col("TIFLASH_INSTANCE", mysql::TypeVarchar, 64),
    ]
}

/// `tableTiFlashIndexesCols` (`pkg/infoschema/tables.go:1531-1546`, 14 columns).
// glue: Go package-level var tableTiFlashIndexesCols (pkg/infoschema/tables.go)
fn table_tiflash_indexes_cols() -> Vec<columnInfo> {
    vec![
        col("TIDB_DATABASE", mysql::TypeVarchar, 64),
        col("TIDB_TABLE", mysql::TypeVarchar, 64),
        col("TABLE_ID", mysql::TypeLonglong, 21),
        col("COLUMN_NAME", mysql::TypeVarchar, 64),
        col("INDEX_NAME", mysql::TypeVarchar, 64),
        col("COLUMN_ID", mysql::TypeLonglong, 64),
        col("INDEX_ID", mysql::TypeLonglong, 21),
        col("INDEX_KIND", mysql::TypeVarchar, 64),
        col("ROWS_STABLE_INDEXED", mysql::TypeLonglong, 64),
        col("ROWS_STABLE_NOT_INDEXED", mysql::TypeLonglong, 64),
        col("ROWS_DELTA_INDEXED", mysql::TypeLonglong, 64),
        col("ROWS_DELTA_NOT_INDEXED", mysql::TypeLonglong, 64),
        col("ERROR_MESSAGE", mysql::TypeVarchar, 1024),
        col("TIFLASH_INSTANCE", mysql::TypeVarchar, 64),
    ]
}

/// `tableDataLockWaitsCols` (`pkg/infoschema/tables.go:1606-1613`, 6 columns).
// glue: Go package-level var tableDataLockWaitsCols (pkg/infoschema/tables.go)
fn table_data_lock_waits_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            comment: "The key that's being waiting on",
            ..col(DataLockWaitsColumnKey, mysql::TypeBlob, UnspecifiedLength)
        },
        columnInfo {
            comment: "Information of the key",
            ..col(
                DataLockWaitsColumnKeyInfo,
                mysql::TypeBlob,
                UnspecifiedLength,
            )
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "Current transaction that's waiting for the lock",
            ..col(DataLockWaitsColumnTrxID, mysql::TypeLonglong, 21)
        },
        columnInfo {
            flag: mysql::NotNullFlag | mysql::UnsignedFlag,
            comment: "The transaction that's holding the lock and blocks the current transaction",
            ..col(
                DataLockWaitsColumnCurrentHoldingTrxID,
                mysql::TypeLonglong,
                21,
            )
        },
        columnInfo {
            comment: "Digest of the SQL that's trying to acquire the lock",
            ..col(DataLockWaitsColumnSQLDigest, mysql::TypeVarchar, 64)
        },
        columnInfo {
            comment: "Digest of the SQL that's trying to acquire the lock",
            ..col(
                DataLockWaitsColumnSQLDigestText,
                mysql::TypeBlob,
                UnspecifiedLength,
            )
        },
    ]
}

/// `columnStatisticsCols` (`pkg/infoschema/tables.go:497-502`, 4 columns).
// glue: Go package-level var columnStatisticsCols (pkg/infoschema/tables.go)
fn column_statistics_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("SCHEMA_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TABLE_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("COLUMN_NAME", mysql::TypeVarchar, 64)
        },
        col("HISTOGRAM", mysql::TypeJSON, 51),
    ]
}

/// `filesCols` (`pkg/infoschema/tables.go:1157-1196`, 38 columns).
// glue: Go package-level var filesCols (pkg/infoschema/tables.go)
fn files_cols() -> Vec<columnInfo> {
    vec![
        col("FILE_ID", mysql::TypeLonglong, 4),
        col("FILE_NAME", mysql::TypeVarchar, 4000),
        col("FILE_TYPE", mysql::TypeVarchar, 20),
        col("TABLESPACE_NAME", mysql::TypeVarchar, 64),
        col("TABLE_CATALOG", mysql::TypeVarchar, 64),
        col("TABLE_SCHEMA", mysql::TypeVarchar, 64),
        col("TABLE_NAME", mysql::TypeVarchar, 64),
        col("LOGFILE_GROUP_NAME", mysql::TypeVarchar, 64),
        col("LOGFILE_GROUP_NUMBER", mysql::TypeLonglong, 32),
        col("ENGINE", mysql::TypeVarchar, 64),
        col("FULLTEXT_KEYS", mysql::TypeVarchar, 64),
        col("DELETED_ROWS", mysql::TypeLonglong, 4),
        col("UPDATE_COUNT", mysql::TypeLonglong, 4),
        col("FREE_EXTENTS", mysql::TypeLonglong, 4),
        col("TOTAL_EXTENTS", mysql::TypeLonglong, 4),
        col("EXTENT_SIZE", mysql::TypeLonglong, 4),
        col("INITIAL_SIZE", mysql::TypeLonglong, 21),
        col("MAXIMUM_SIZE", mysql::TypeLonglong, 21),
        col("AUTOEXTEND_SIZE", mysql::TypeLonglong, 21),
        col("CREATION_TIME", mysql::TypeDatetime, UnspecifiedLength),
        col("LAST_UPDATE_TIME", mysql::TypeDatetime, UnspecifiedLength),
        col("LAST_ACCESS_TIME", mysql::TypeDatetime, UnspecifiedLength),
        col("RECOVER_TIME", mysql::TypeLonglong, 4),
        col("TRANSACTION_COUNTER", mysql::TypeLonglong, 4),
        col("VERSION", mysql::TypeLonglong, 21),
        col("ROW_FORMAT", mysql::TypeVarchar, 10),
        col("TABLE_ROWS", mysql::TypeLonglong, 21),
        col("AVG_ROW_LENGTH", mysql::TypeLonglong, 21),
        col("DATA_LENGTH", mysql::TypeLonglong, 21),
        col("MAX_DATA_LENGTH", mysql::TypeLonglong, 21),
        col("INDEX_LENGTH", mysql::TypeLonglong, 21),
        col("DATA_FREE", mysql::TypeLonglong, 21),
        col("CREATE_TIME", mysql::TypeDatetime, UnspecifiedLength),
        col("UPDATE_TIME", mysql::TypeDatetime, UnspecifiedLength),
        col("CHECK_TIME", mysql::TypeDatetime, UnspecifiedLength),
        col("CHECKSUM", mysql::TypeLonglong, 21),
        col("STATUS", mysql::TypeVarchar, 20),
        col("EXTRA", mysql::TypeVarchar, 255),
    ]
}

/// `sessionVarCols` (`pkg/infoschema/tables.go:594-597`, 2 columns).
// glue: Go package-level var sessionVarCols (pkg/infoschema/tables.go)
fn session_var_cols() -> Vec<columnInfo> {
    vec![
        col("VARIABLE_NAME", mysql::TypeVarchar, 64),
        col("VARIABLE_VALUE", mysql::TypeVarchar, 1024),
    ]
}

/// `pluginsCols` (`pkg/infoschema/tables.go:600-612`, 11 columns).
// glue: Go package-level var pluginsCols (pkg/infoschema/tables.go)
fn plugins_cols() -> Vec<columnInfo> {
    vec![
        col("PLUGIN_NAME", mysql::TypeVarchar, 64),
        col("PLUGIN_VERSION", mysql::TypeVarchar, 20),
        col("PLUGIN_STATUS", mysql::TypeVarchar, 10),
        col("PLUGIN_TYPE", mysql::TypeVarchar, 80),
        col("PLUGIN_TYPE_VERSION", mysql::TypeVarchar, 20),
        col("PLUGIN_LIBRARY", mysql::TypeVarchar, 64),
        col("PLUGIN_LIBRARY_VERSION", mysql::TypeVarchar, 20),
        col("PLUGIN_AUTHOR", mysql::TypeVarchar, 64),
        col("PLUGIN_DESCRIPTION", mysql::TypeLongBlob, UnspecifiedLength),
        col("PLUGIN_LICENSE", mysql::TypeVarchar, 80),
        col("LOAD_OPTION", mysql::TypeVarchar, 64),
    ]
}

/// `tableTriggersCols` (`pkg/infoschema/tables.go:655-678`, 22 columns).
// glue: Go package-level var tableTriggersCols (pkg/infoschema/tables.go)
fn table_triggers_cols() -> Vec<columnInfo> {
    vec![
        col("TRIGGER_CATALOG", mysql::TypeVarchar, 512),
        col("TRIGGER_SCHEMA", mysql::TypeVarchar, 64),
        col("TRIGGER_NAME", mysql::TypeVarchar, 64),
        col("EVENT_MANIPULATION", mysql::TypeVarchar, 6),
        col("EVENT_OBJECT_CATALOG", mysql::TypeVarchar, 512),
        col("EVENT_OBJECT_SCHEMA", mysql::TypeVarchar, 64),
        col("EVENT_OBJECT_TABLE", mysql::TypeVarchar, 64),
        col("ACTION_ORDER", mysql::TypeLonglong, 4),
        col("ACTION_CONDITION", mysql::TypeBlob, UnspecifiedLength),
        col("ACTION_STATEMENT", mysql::TypeBlob, UnspecifiedLength),
        col("ACTION_ORIENTATION", mysql::TypeVarchar, 9),
        col("ACTION_TIMING", mysql::TypeVarchar, 6),
        col("ACTION_REFERENCE_OLD_TABLE", mysql::TypeVarchar, 64),
        col("ACTION_REFERENCE_NEW_TABLE", mysql::TypeVarchar, 64),
        col("ACTION_REFERENCE_OLD_ROW", mysql::TypeVarchar, 3),
        col("ACTION_REFERENCE_NEW_ROW", mysql::TypeVarchar, 3),
        col("CREATED", mysql::TypeDatetime, 2),
        col("SQL_MODE", mysql::TypeVarchar, 8192),
        col("DEFINER", mysql::TypeVarchar, 77),
        col("CHARACTER_SET_CLIENT", mysql::TypeVarchar, 32),
        col("COLLATION_CONNECTION", mysql::TypeVarchar, 32),
        col("DATABASE_COLLATION", mysql::TypeVarchar, 32),
    ]
}

/// `tableRoutinesCols` (`pkg/infoschema/tables.go:736-768`, 31 columns).
// glue: Go package-level var tableRoutinesCols (pkg/infoschema/tables.go)
fn table_routines_cols() -> Vec<columnInfo> {
    let def_zero_dt = || {
        AnyValue::Value(tidb_base::gostd::json::Value::String(
            "0000-00-00 00:00:00".to_owned(),
        ))
    };
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("SPECIFIC_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("ROUTINE_CATALOG", mysql::TypeVarchar, 512)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("ROUTINE_SCHEMA", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("ROUTINE_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("ROUTINE_TYPE", mysql::TypeVarchar, 9)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("DATA_TYPE", mysql::TypeVarchar, 64)
        },
        col("CHARACTER_MAXIMUM_LENGTH", mysql::TypeLong, 21),
        col("CHARACTER_OCTET_LENGTH", mysql::TypeLong, 21),
        col("NUMERIC_PRECISION", mysql::TypeLonglong, 21),
        col("NUMERIC_SCALE", mysql::TypeLong, 21),
        col("DATETIME_PRECISION", mysql::TypeLonglong, 21),
        col("CHARACTER_SET_NAME", mysql::TypeVarchar, 64),
        col("COLLATION_NAME", mysql::TypeVarchar, 64),
        col("DTD_IDENTIFIER", mysql::TypeLongBlob, 0),
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("ROUTINE_BODY", mysql::TypeVarchar, 8)
        },
        col("ROUTINE_DEFINITION", mysql::TypeLongBlob, 0),
        col("EXTERNAL_NAME", mysql::TypeVarchar, 64),
        col("EXTERNAL_LANGUAGE", mysql::TypeVarchar, 64),
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("PARAMETER_STYLE", mysql::TypeVarchar, 8)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("IS_DETERMINISTIC", mysql::TypeVarchar, 3)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("SQL_DATA_ACCESS", mysql::TypeVarchar, 64)
        },
        col("SQL_PATH", mysql::TypeVarchar, 64),
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("SECURITY_TYPE", mysql::TypeVarchar, 7)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_zero_dt(),
            ..col("CREATED", mysql::TypeDatetime, 0)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_zero_dt(),
            ..col("LAST_ALTERED", mysql::TypeDatetime, 0)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("SQL_MODE", mysql::TypeVarchar, 8192)
        },
        col("ROUTINE_COMMENT", mysql::TypeLongBlob, 0),
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("DEFINER", mysql::TypeVarchar, 77)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CHARACTER_SET_CLIENT", mysql::TypeVarchar, 32)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("COLLATION_CONNECTION", mysql::TypeVarchar, 32)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("DATABASE_COLLATION", mysql::TypeVarchar, 32)
        },
    ]
}

/// `tableParametersCols` (`pkg/infoschema/tables.go:770-787`, 16 columns).
// glue: Go package-level var tableParametersCols (pkg/infoschema/tables.go)
fn table_parameters_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("SPECIFIC_CATALOG", mysql::TypeVarchar, 512)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("SPECIFIC_SCHEMA", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("SPECIFIC_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("ORDINAL_POSITION", mysql::TypeVarchar, 21)
        },
        col("PARAMETER_MODE", mysql::TypeVarchar, 5),
        col("PARAMETER_NAME", mysql::TypeVarchar, 64),
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("DATA_TYPE", mysql::TypeVarchar, 64)
        },
        col("CHARACTER_MAXIMUM_LENGTH", mysql::TypeVarchar, 21),
        col("CHARACTER_OCTET_LENGTH", mysql::TypeVarchar, 21),
        col("NUMERIC_PRECISION", mysql::TypeVarchar, 21),
        col("NUMERIC_SCALE", mysql::TypeVarchar, 21),
        col("DATETIME_PRECISION", mysql::TypeVarchar, 21),
        col("CHARACTER_SET_NAME", mysql::TypeVarchar, 64),
        col("COLLATION_NAME", mysql::TypeVarchar, 64),
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("DTD_IDENTIFIER", mysql::TypeLongBlob, 0)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("ROUTINE_TYPE", mysql::TypeVarchar, 9)
        },
    ]
}

/// `tableEventsCols` (`pkg/infoschema/tables.go:789-814`, 24 columns).
// glue: Go package-level var tableEventsCols (pkg/infoschema/tables.go)
fn table_events_cols() -> Vec<columnInfo> {
    let def_zero_dt = || {
        AnyValue::Value(tidb_base::gostd::json::Value::String(
            "0000-00-00 00:00:00".to_owned(),
        ))
    };
    let def_zero = || AnyValue::Value(tidb_base::gostd::json::Value::Int(0));
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("EVENT_CATALOG", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("EVENT_SCHEMA", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("EVENT_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("DEFINER", mysql::TypeVarchar, 77)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("TIME_ZONE", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("EVENT_BODY", mysql::TypeVarchar, 8)
        },
        col("EVENT_DEFINITION", mysql::TypeLongBlob, 0),
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("EVENT_TYPE", mysql::TypeVarchar, 9)
        },
        col("EXECUTE_AT", mysql::TypeDatetime, 0),
        col("INTERVAL_VALUE", mysql::TypeVarchar, 256),
        col("INTERVAL_FIELD", mysql::TypeVarchar, 18),
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("SQL_MODE", mysql::TypeVarchar, 8192)
        },
        col("STARTS", mysql::TypeDatetime, 0),
        col("ENDS", mysql::TypeDatetime, 0),
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("STATUS", mysql::TypeVarchar, 18)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("ON_COMPLETION", mysql::TypeVarchar, 12)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_zero_dt(),
            ..col("CREATED", mysql::TypeDatetime, 0)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_zero_dt(),
            ..col("LAST_ALTERED", mysql::TypeDatetime, 0)
        },
        col("LAST_EXECUTED", mysql::TypeDatetime, 0),
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("EVENT_COMMENT", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_zero(),
            ..col("ORIGINATOR", mysql::TypeLong, 10)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("CHARACTER_SET_CLIENT", mysql::TypeVarchar, 32)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("COLLATION_CONNECTION", mysql::TypeVarchar, 32)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("DATABASE_COLLATION", mysql::TypeVarchar, 32)
        },
    ]
}

/// `tableGlobalStatusCols` (`pkg/infoschema/tables.go:816-819`, 2 columns).
// glue: Go package-level var tableGlobalStatusCols (pkg/infoschema/tables.go)
fn table_global_status_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("VARIABLE_NAME", mysql::TypeVarchar, 64)
        },
        col("VARIABLE_VALUE", mysql::TypeVarchar, 1024),
    ]
}

/// `tableGlobalVariablesCols` (`pkg/infoschema/tables.go:821-824`, 2 columns).
// glue: Go package-level var tableGlobalVariablesCols (pkg/infoschema/tables.go)
fn table_global_variables_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("VARIABLE_NAME", mysql::TypeVarchar, 64)
        },
        col("VARIABLE_VALUE", mysql::TypeVarchar, 1024),
    ]
}

/// `tableSessionStatusCols` (`pkg/infoschema/tables.go:826-829`, 2 columns).
// glue: Go package-level var tableSessionStatusCols (pkg/infoschema/tables.go)
fn table_session_status_cols() -> Vec<columnInfo> {
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            ..col("VARIABLE_NAME", mysql::TypeVarchar, 64)
        },
        col("VARIABLE_VALUE", mysql::TypeVarchar, 1024),
    ]
}

/// `tableOptimizerTraceCols` (`pkg/infoschema/tables.go:831-836`, 4 columns).
// glue: Go package-level var tableOptimizerTraceCols (pkg/infoschema/tables.go)
fn table_optimizer_trace_cols() -> Vec<columnInfo> {
    let def_empty = || AnyValue::Value(tidb_base::gostd::json::Value::String(String::new()));
    let def_zero = || AnyValue::Value(tidb_base::gostd::json::Value::Int(0));
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_empty(),
            ..col("QUERY", mysql::TypeLongBlob, 0)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_empty(),
            ..col("TRACE", mysql::TypeLongBlob, 0)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_zero(),
            ..col("MISSING_BYTES_BEYOND_MAX_MEM_SIZE", mysql::TypeShort, 20)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_zero(),
            ..col("INSUFFICIENT_PRIVILEGES", mysql::TypeTiny, 1)
        },
    ]
}

/// `tableTableSpacesCols` (`pkg/infoschema/tables.go:838-848`, 9 columns).
// glue: Go package-level var tableTableSpacesCols (pkg/infoschema/tables.go)
fn table_table_spaces_cols() -> Vec<columnInfo> {
    let def_empty = || AnyValue::Value(tidb_base::gostd::json::Value::String(String::new()));
    vec![
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_empty(),
            ..col("TABLESPACE_NAME", mysql::TypeVarchar, 64)
        },
        columnInfo {
            flag: mysql::NotNullFlag,
            deflt: def_empty(),
            ..col("ENGINE", mysql::TypeVarchar, 64)
        },
        col("TABLESPACE_TYPE", mysql::TypeVarchar, 64),
        col("LOGFILE_GROUP_NAME", mysql::TypeVarchar, 64),
        col("EXTENT_SIZE", mysql::TypeLonglong, 21),
        col("AUTOEXTEND_SIZE", mysql::TypeLonglong, 21),
        col("MAXIMUM_SIZE", mysql::TypeLonglong, 21),
        col("NODEGROUP_ID", mysql::TypeLonglong, 21),
        col("TABLESPACE_COMMENT", mysql::TypeVarchar, 2048),
    ]
}

/// `tableTiDBIndexUsage` (`pkg/infoschema/tables.go:1738-1753`, 14 columns).
// glue: Go package-level var tableTiDBIndexUsage (pkg/infoschema/tables.go)
fn table_tidb_index_usage_cols() -> Vec<columnInfo> {
    vec![
        col("TABLE_SCHEMA", mysql::TypeVarchar, 64),
        col("TABLE_NAME", mysql::TypeVarchar, 64),
        col("INDEX_NAME", mysql::TypeVarchar, 64),
        col("QUERY_TOTAL", mysql::TypeLonglong, 21),
        col("KV_REQ_TOTAL", mysql::TypeLonglong, 21),
        col("ROWS_ACCESS_TOTAL", mysql::TypeLonglong, 21),
        col("PERCENTAGE_ACCESS_0", mysql::TypeLonglong, 21),
        col("PERCENTAGE_ACCESS_0_1", mysql::TypeLonglong, 21),
        col("PERCENTAGE_ACCESS_1_10", mysql::TypeLonglong, 21),
        col("PERCENTAGE_ACCESS_10_20", mysql::TypeLonglong, 21),
        col("PERCENTAGE_ACCESS_20_50", mysql::TypeLonglong, 21),
        col("PERCENTAGE_ACCESS_50_100", mysql::TypeLonglong, 21),
        col("PERCENTAGE_ACCESS_100", mysql::TypeLonglong, 21),
        col("LAST_ACCESS_TIME", mysql::TypeDatetime, 21),
    ]
}

/// M-MAPORDER), then the cluster tables `cluster.go`'s `init` adds for them.
pub static TABLE_NAME_TO_COLUMNS: LazyLock<Vec<(&'static str, Vec<columnInfo>)>> =
    LazyLock::new(|| {
        let mut m = vec![
            (TableSchemata, schemata_cols()),
            (TableTables, tables_cols()),
            (TableColumns, columns_cols()),
            (tableColumnStatistics, column_statistics_cols()),
            (TableStatistics, statistics_cols()),
            (TableCharacterSets, charset_cols()),
            (TableCollations, collations_cols()),
            (tableFiles, files_cols()),
            (TableProfiling, profiling_cols()),
            (TablePartitions, partitions_cols()),
            (TableKeyColumn, key_column_usage_cols()),
            (TableReferConst, refer_const_cols()),
            (TableSessionVar, session_var_cols()),
            (tablePlugins, plugins_cols()),
            (TableConstraints, table_constraints_cols()),
            (tableTriggers, table_triggers_cols()),
            (TableUserPrivileges, table_user_privileges_cols()),
            (TableSchemaPrivileges, table_schema_privileges_cols()),
            (TableTablePrivileges, table_table_privileges_cols()),
            (TableColumnPrivileges, table_column_privileges_cols()),
            (TableEngines, table_engines_cols()),
            (TableViews, table_views_cols()),
            (tableRoutines, table_routines_cols()),
            (tableParameters, table_parameters_cols()),
            (tableEvents, table_events_cols()),
            (tableGlobalStatus, table_global_status_cols()),
            (tableGlobalVariables, table_global_variables_cols()),
            (tableSessionStatus, table_session_status_cols()),
            (tableOptimizerTrace, table_optimizer_trace_cols()),
            (tableTableSpaces, table_table_spaces_cols()),
            (
                TableCollationCharacterSetApplicability,
                table_collation_character_set_applicability_cols(),
            ),
            (TableProcesslist, table_processlist_cols()),
            (TableTiDBIndexes, table_tidb_indexes_cols()),
            (TableSlowQuery, slow_query_cols()),
            (TableTiDBHotRegions, table_tidb_hot_regions_cols()),
            (
                TableTiDBHotRegionsHistory,
                get_table_tidb_hot_regions_history_cols(),
            ),
            (TableTiKVStoreStatus, table_tikv_store_status_cols()),
            (TableAnalyzeStatus, table_analyze_status_cols()),
            (TableTiKVRegionStatus, table_tikv_region_status_cols()),
            (TableTiKVRegionPeers, get_table_tikv_region_peers_cols()),
            (TableStorageStats, table_storage_stats_cols()),
            (TableAttributes, table_attributes_cols()),
            (TableResourceGroups, table_resource_groups_cols()),
            (TableTiDBServersInfo, table_tidb_servers_info_cols()),
            (TableClusterInfo, table_cluster_info_cols()),
            (TableClusterConfig, table_cluster_config_cols()),
            (TableClusterLog, table_cluster_log_cols()),
            (TableClusterLoad, table_cluster_load_cols()),
            (TableClusterHardware, table_cluster_hardware_cols()),
            (TableClusterSystemInfo, table_cluster_system_info_cols()),
            (TableTiFlashReplica, table_tiflash_replica_cols()),
            (TableInspectionResult, table_inspection_result_cols()),
            (TableMetricSummary, table_metric_summary_cols()),
            (
                TableMetricSummaryByLabel,
                table_metric_summary_by_label_cols(),
            ),
            (TableMetricTables, table_metric_tables_cols()),
            (TableInspectionSummary, table_inspection_summary_cols()),
            (TableInspectionRules, table_inspection_rules_cols()),
            (TableDDLJobs, table_ddl_jobs_cols()),
            (TableSequences, table_sequences_cols()),
            (TableStatementsSummary, table_statements_summary_cols()),
            (
                TableStatementsSummaryHistory,
                table_statements_summary_cols(),
            ),
            (
                TableStatementsSummaryEvicted,
                table_statements_summary_evicted_cols(),
            ),
            (
                TableClientErrorsSummaryGlobal,
                table_client_errors_summary_global_cols(),
            ),
            (
                TableClientErrorsSummaryByUser,
                table_client_errors_summary_by_user_cols(),
            ),
            (
                TableClientErrorsSummaryByHost,
                table_client_errors_summary_by_host_cols(),
            ),
            (TableTiDBTrx, table_tidb_trx_cols()),
            (TableDeadlocks, table_deadlocks_cols()),
            (TableDataLockWaits, table_data_lock_waits_cols()),
            (TableTiFlashTables, table_tiflash_tables_cols()),
            (TableTiFlashSegments, table_tiflash_segments_cols()),
            (TableTiFlashIndexes, table_tiflash_indexes_cols()),
            (TablePlacementPolicies, table_placement_policies_cols()),
            (TableTrxSummary, table_trx_summary_cols()),
            (TableVariablesInfo, table_variables_info_cols()),
            (TableUserAttributes, table_user_attributes_cols()),
            (TableMemoryUsage, table_memory_usage_cols()),
            (
                TableMemoryUsageOpsHistory,
                table_memory_usage_ops_history_cols(),
            ),
            (TableRunawayWatches, table_runaway_watches_cols()),
            (TableCheckConstraints, table_check_constraints_cols()),
            (
                TableTiDBCheckConstraints,
                table_tidb_check_constraints_cols(),
            ),
            (TableKeywords, table_keywords_cols()),
            (TableTiDBIndexUsage, table_tidb_index_usage_cols()),
        ];
        crate::cluster::init(&mut m);
        m
    });

// go: buildColumnInfo L1
fn build_column_info(col_id: i64, col: &columnInfo) -> ColumnInfo {
    let mut m_charset = gocharset::CharsetBin;
    let mut m_collation = gocharset::CharsetBin;
    if col.tp == mysql::TypeVarchar
        || col.tp == mysql::TypeBlob
        || col.tp == mysql::TypeLongBlob
        || col.tp == mysql::TypeEnum
    {
        m_charset = gocharset::CharsetUTF8MB4;
        m_collation = gocharset::CollationUTF8MB4;
    }
    let mut field_type = FieldType::default();
    field_type.set_type(col.tp);
    field_type.set_charset(m_charset);
    field_type.set_collate(m_collation);
    field_type.set_flen(col.size);
    field_type.set_decimal(col.decimal);
    field_type.set_flag(col.flag);
    field_type.set_elems(
        col.enum_elems
            .as_ref()
            .map(|e| e.iter().map(|s| s.as_bytes().to_vec()).collect()),
    );
    ColumnInfo {
        id: col_id,
        name: CIStr::new(col.name),
        field_type,
        state: StatePublic,
        default_value: col.deflt.clone(),
        comment: col.comment.to_owned(),
        ..ColumnInfo::default()
    }
}

// go: buildTableMeta L1
pub fn build_table_meta(table_name: &str, cs: &[columnInfo]) -> TableInfo {
    let mut cols = Vec::with_capacity(cs.len());
    let mut primary_indices: Vec<Arc<IndexInfo>> = Vec::with_capacity(1);
    let mut tbl_info = TableInfo {
        name: CIStr::new(table_name),
        state: StatePublic,
        charset: mysql::DefaultCharset.to_owned(),
        collate: mysql::DefaultCollationName.to_owned(),
        ..TableInfo::default()
    };
    for (offset, c) in cs.iter().enumerate() {
        if tbl_info.name.o == crate::cluster::ClusterTableSlowLog && mysql::has_pri_key_flag(c.flag)
        {
            match c.tp {
                mysql::TypeLong
                | mysql::TypeLonglong
                | mysql::TypeTiny
                | mysql::TypeShort
                | mysql::TypeInt24 => {
                    tbl_info.pk_is_handle = true;
                }
                _ => {
                    tbl_info.is_common_handle = true;
                    tbl_info.common_handle_version = 1;
                    let index = IndexInfo {
                        name: CIStr::new("primary"),
                        state: StatePublic,
                        primary: true,
                        unique: true,
                        columns: Some(vec![IndexColumn {
                            name: CIStr::new(c.name),
                            offset: offset as isize,
                            length: UnspecifiedLength,
                            ..IndexColumn::default()
                        }]),
                        ..IndexInfo::default()
                    };
                    primary_indices.push(Arc::new(index));
                    tbl_info.indices = Some(primary_indices.clone());
                }
            }
        }
        cols.push(build_column_info(offset as i64, c));
    }
    for (i, col) in cols.iter_mut().enumerate() {
        col.offset = i as isize;
    }
    tbl_info.columns = Some(cols.into_iter().map(Arc::new).collect());
    tbl_info
}

// go: createInfoSchemaTable L1
pub(crate) fn create_info_schema_table(
    _allocs: Allocators,
    _factory: Option<&Factory>,
    meta: Arc<TableInfo>,
) -> Result<TableRef, Error> {
    let columns: Vec<ColumnRef> = meta
        .columns
        .iter()
        .flatten()
        .map(|col| Arc::new(column::to_column(Arc::clone(col))))
        .collect();
    let mut tp = VirtualTable;
    if crate::cluster::is_cluster_table_by_name(&InformationSchemaName.o, &meta.name.o) {
        tp = ClusterTable;
    }
    let mem_size = crate::table::table_info_mem_size(&meta);
    Ok(Arc::new(infoschemaTable {
        meta,
        cols: columns,
        tp,
        mem_size,
        no_key: Key::default(),
    }))
}

/// `infoschemaTable`: a table of `INFORMATION_SCHEMA`. It stores no data; the read-only half
/// of Go's methods is here (the record mutations are the write path, D06.4 spec §1.2).
#[allow(non_camel_case_types)]
pub struct infoschemaTable {
    pub(crate) meta: Arc<TableInfo>,
    pub(crate) cols: Vec<ColumnRef>,
    pub(crate) tp: Type,
    /// The heap size the schema cache charges (exception A3).
    pub(crate) mem_size: u64,
    /// Go's `RecordPrefix` / `IndexPrefix` return `nil`.
    pub(crate) no_key: Key,
}

impl Table for infoschemaTable {
    /// Cols implements table.Table Cols interface.
    // go: infoschemaTable.Cols L1
    fn cols(&self) -> &[ColumnRef] {
        &self.cols
    }

    /// VisibleCols implements table.Table VisibleCols interface.
    // go: infoschemaTable.VisibleCols L1
    fn visible_cols(&self) -> &[ColumnRef] {
        &self.cols
    }

    /// HiddenCols implements table.Table HiddenCols interface.
    // go: infoschemaTable.HiddenCols L1
    fn hidden_cols(&self) -> &[ColumnRef] {
        &[]
    }

    /// WritableCols implements table.Table WritableCols interface.
    // go: infoschemaTable.WritableCols L1
    fn writable_cols(&self) -> &[ColumnRef] {
        &self.cols
    }

    /// DeletableCols implements table DeletableCols interface.
    // go: infoschemaTable.DeletableCols L1
    fn deletable_cols(&self) -> &[ColumnRef] {
        &self.cols
    }

    /// FullHiddenColsAndVisibleCols implements table FullHiddenColsAndVisibleCols interface.
    // go: infoschemaTable.FullHiddenColsAndVisibleCols L1
    fn full_hidden_cols_and_visible_cols(&self) -> &[ColumnRef] {
        &self.cols
    }

    /// Indices implements table.Table Indices interface.
    // go: infoschemaTable.Indices L1
    fn indices(&self) -> &[IndexRef] {
        &[]
    }

    /// DeletableIndices implements table.Table DeletableIndices interface.
    // go: infoschemaTable.DeletableIndices L1
    fn deletable_indices(&self) -> &[IndexRef] {
        &[]
    }

    /// RecordPrefix implements table.Table RecordPrefix interface.
    // go: infoschemaTable.RecordPrefix L1
    fn record_prefix(&self) -> &Key {
        &self.no_key
    }

    /// IndexPrefix implements table.Table IndexPrefix interface.
    // go: infoschemaTable.IndexPrefix L1
    fn index_prefix(&self) -> &Key {
        &self.no_key
    }

    /// Allocators implements table.Table Allocators interface.
    // go: infoschemaTable.Allocators L1
    fn allocators(&self) -> Allocators {
        Allocators::default()
    }

    /// Meta implements table.Table Meta interface.
    // go: infoschemaTable.Meta L1
    fn meta(&self) -> &Arc<TableInfo> {
        &self.meta
    }

    /// Type implements table.Table Type interface.
    // go: infoschemaTable.Type L1
    fn type_(&self) -> Type {
        self.tp
    }

    /// GetPartitionedTable implements table.Table GetPartitionedTable interface.
    // go: infoschemaTable.GetPartitionedTable L1
    fn get_partitioned_table(&self) -> Option<&dyn PartitionedTable> {
        None
    }

    // glue: type assertion t.(table.PhysicalTable) (M-IFACE)
    fn as_physical_table(&self) -> Option<&dyn PhysicalTable> {
        Some(self)
    }

    // glue: type assertion t.(table.CachedTable) (M-IFACE)
    fn as_cached_table(&self) -> Option<&dyn CachedTable> {
        None
    }

    // glue: A3
    fn mem_size(&self) -> u64 {
        self.mem_size
    }

    // glue: type assertion (M-IFACE)
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl infoschemaTable {
    /// IterRecords implements table.Table IterRecords interface (`pkg/infoschema/tables.go:2423`).
    // go: infoschemaTable.IterRecords L1
    pub fn iter_records<F>(&self, _fn: F) -> Result<(), Error>
    where
        F: FnMut(&[tidb_types::datum::Datum]) -> Result<bool, Error>,
    {
        Ok(())
    }
}

impl PhysicalTable for infoschemaTable {
    /// GetPhysicalID implements table.Table GetPhysicalID interface.
    // go: infoschemaTable.GetPhysicalID L1
    fn get_physical_id(&self) -> i64 {
        self.meta.id
    }
}

/// Shared empty `TableInfo` sentinel for [`DummyVirtualTable::meta`].
static EMPTY_VIRTUAL_TABLE_INFO: LazyLock<Arc<TableInfo>> =
    LazyLock::new(|| Arc::new(TableInfo::default()));

/// `VirtualTable` is a dummy `table.Table` implementation (`pkg/infoschema/tables.go:2522-2613`),
/// embedded by `perfSchemaTable` to provide default `RecordPrefix`, `IndexPrefix`, and `Allocators`.
///
/// Write-path mutation methods (`WritableConstraint`, `AddRecord`, `RemoveRecord`, `UpdateRecord`)
/// are omitted from `table::Table` per D06.4 spec §1.2.
#[derive(Debug, Default)]
pub struct DummyVirtualTable {
    no_key: Key,
}

impl Table for DummyVirtualTable {
    /// Cols implements table.Table Cols interface.
    // go: VirtualTable.Cols L1
    fn cols(&self) -> &[ColumnRef] {
        &[]
    }

    /// VisibleCols implements table.Table VisibleCols interface.
    // go: VirtualTable.VisibleCols L1
    fn visible_cols(&self) -> &[ColumnRef] {
        &[]
    }

    /// HiddenCols implements table.Table HiddenCols interface.
    // go: VirtualTable.HiddenCols L1
    fn hidden_cols(&self) -> &[ColumnRef] {
        &[]
    }

    /// WritableCols implements table.Table WritableCols interface.
    // go: VirtualTable.WritableCols L1
    fn writable_cols(&self) -> &[ColumnRef] {
        &[]
    }

    /// DeletableCols implements table.Table DeletableCols interface.
    // go: VirtualTable.DeletableCols L1
    fn deletable_cols(&self) -> &[ColumnRef] {
        &[]
    }

    /// FullHiddenColsAndVisibleCols implements table.Table FullHiddenColsAndVisibleCols interface.
    // go: VirtualTable.FullHiddenColsAndVisibleCols L1
    fn full_hidden_cols_and_visible_cols(&self) -> &[ColumnRef] {
        &[]
    }

    /// Indices implements table.Table Indices interface.
    // go: VirtualTable.Indices L1
    fn indices(&self) -> &[IndexRef] {
        &[]
    }

    /// DeletableIndices implements table.Table DeletableIndices interface.
    // go: VirtualTable.DeletableIndices L1
    fn deletable_indices(&self) -> &[IndexRef] {
        &[]
    }

    /// RecordPrefix implements table.Table RecordPrefix interface.
    // go: VirtualTable.RecordPrefix L1
    fn record_prefix(&self) -> &Key {
        &self.no_key
    }

    /// IndexPrefix implements table.Table IndexPrefix interface.
    // go: VirtualTable.IndexPrefix L1
    fn index_prefix(&self) -> &Key {
        &self.no_key
    }

    /// Allocators implements table.Table Allocators interface.
    // go: VirtualTable.Allocators L1
    fn allocators(&self) -> Allocators {
        Allocators::default()
    }

    /// Meta implements table.Table Meta interface.
    // go: VirtualTable.Meta L2 (Rust Table::meta is non-null &Arc<TableInfo>; returns empty TableInfo sentinel instead of nil)
    fn meta(&self) -> &Arc<TableInfo> {
        &EMPTY_VIRTUAL_TABLE_INFO
    }

    /// Type implements table.Table Type interface.
    // go: VirtualTable.Type L1
    fn type_(&self) -> Type {
        VirtualTable
    }

    // glue: Table::get_partitioned_table default for DummyVirtualTable
    fn get_partitioned_table(&self) -> Option<&dyn PartitionedTable> {
        None
    }

    // glue: type assertion t.(table.PhysicalTable) (M-IFACE)
    fn as_physical_table(&self) -> Option<&dyn PhysicalTable> {
        Some(self)
    }

    // glue: type assertion t.(table.CachedTable) (M-IFACE)
    fn as_cached_table(&self) -> Option<&dyn CachedTable> {
        None
    }

    // glue: A3
    fn mem_size(&self) -> u64 {
        0
    }

    // glue: type assertion (M-IFACE)
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl PhysicalTable for DummyVirtualTable {
    /// GetPhysicalID implements table.Table GetPhysicalID interface.
    // go: VirtualTable.GetPhysicalID L1
    fn get_physical_id(&self) -> i64 {
        0
    }
}

/// Checks if a given sysvar is hidden according to SEM and privileges
/// (`pkg/infoschema/tables.go:2253-2262`). `sees_restricted` is whether the user has
/// `RESTRICTED_VARIABLES_ADMIN`, or the session has no privilege manager.
// go: SysVarHiddenForSem L2 (the caller, which has the session, checks the privilege)
pub fn sys_var_hidden_for_sem(sees_restricted: bool, sys_var_name_in_lower: &str) -> bool {
    tidb_base::sem::is_enabled()
        && tidb_base::sem::is_invisible_sys_var(sys_var_name_in_lower)
        && !sees_restricted
}

/// Returns the `[VARIABLE_NAME, VARIABLE_VALUE]` rows of all system variables for
/// `INFORMATION_SCHEMA.SESSION_VARIABLES` and `PERFORMANCE_SCHEMA.SESSION_VARIABLES`
/// (`pkg/infoschema/tables.go:2265-2282`).
// go: GetDataFromSessionVariables L2 (no context arg; deterministic REGISTRY order, M-MAPORDER)
pub fn get_data_from_session_variables(
    session_vars: &mut tidb_sessionctx::variable::session::SessionVars,
    sees_restricted: bool,
) -> Result<Vec<Vec<tidb_types::datum::Datum>>, Error> {
    let sys_vars: Vec<_> = tidb_sessionctx::variable::get_sys_vars().collect();
    let mut rows = Vec::with_capacity(sys_vars.len());
    for v in sys_vars {
        if sys_var_hidden_for_sem(sees_restricted, v.name) {
            continue;
        }
        let value = session_vars.get_session_or_global_system_var(v.name)?;
        rows.push(vec![
            tidb_types::datum::new_string_datum(v.name),
            tidb_types::datum::new_string_datum(value),
        ]);
    }
    Ok(rows)
}

/// Produces the rows for `PERFORMANCE_SCHEMA.SESSION_CONNECT_ATTRS` (`same_account = false`)
/// and `PERFORMANCE_SCHEMA.SESSION_ACCOUNT_CONNECT_ATTRS` (`same_account = true`)
/// (`pkg/infoschema/tables.go:2285-2317`).
// go: GetDataFromSessionConnectAttrs L2 (sorts connection IDs ascending for deterministic output, M-MAPORDER)
pub fn get_data_from_session_connect_attrs(
    sm: Option<&dyn tidb_sessionctx::session_mgr::SessionManager>,
    user: Option<&tidb_parser::auth::UserIdentity>,
    same_account: bool,
) -> Result<Vec<Vec<tidb_types::datum::Datum>>, Error> {
    let Some(sm) = sm else {
        return Ok(Vec::new());
    };
    let filter_user = if same_account { user } else { None };
    let all_attrs = sm.get_con_attrs(filter_user);
    let mut pids: Vec<u64> = all_attrs.keys().copied().collect();
    pids.sort_unstable();
    let mut rows = Vec::with_capacity(all_attrs.len() * 10);
    for pid in pids {
        let attrs = &all_attrs[&pid];
        let mut attrnames: Vec<&str> = attrs.keys().map(String::as_str).collect();
        attrnames.sort_unstable();
        for (ord, attrkey) in attrnames.into_iter().enumerate() {
            rows.push(vec![
                tidb_types::datum::new_uint_datum(pid),
                tidb_types::datum::new_string_datum(attrkey),
                tidb_types::datum::new_string_datum(attrs[attrkey].as_str()),
                tidb_types::datum::new_int_datum(ord as i64),
            ]);
        }
    }
    Ok(rows)
}

/// Sorted lowercase list of all 93 `INFORMATION_SCHEMA` memory/cluster tables defined in
/// Go TiDB v8.5.8 (`pkg/infoschema/tables.go:tableNameToColumns` + `cluster.go:init`).
pub const ALL_GO_INFORMATION_SCHEMA_TABLES: &[&str] = &[
    "analyze_status",
    "attributes",
    "character_sets",
    "check_constraints",
    "client_errors_summary_by_host",
    "client_errors_summary_by_user",
    "client_errors_summary_global",
    "cluster_config",
    "cluster_deadlocks",
    "cluster_hardware",
    "cluster_info",
    "cluster_load",
    "cluster_log",
    "cluster_memory_usage",
    "cluster_memory_usage_ops_history",
    "cluster_processlist",
    "cluster_slow_query",
    "cluster_statements_summary",
    "cluster_statements_summary_evicted",
    "cluster_statements_summary_history",
    "cluster_systeminfo",
    "cluster_tidb_index_usage",
    "cluster_tidb_trx",
    "cluster_trx_summary",
    "collation_character_set_applicability",
    "collations",
    "column_privileges",
    "column_statistics",
    "columns",
    "data_lock_waits",
    "ddl_jobs",
    "deadlocks",
    "engines",
    "events",
    "files",
    "global_status",
    "global_variables",
    "inspection_result",
    "inspection_rules",
    "inspection_summary",
    "key_column_usage",
    "keywords",
    "memory_usage",
    "memory_usage_ops_history",
    "metrics_summary",
    "metrics_summary_by_label",
    "metrics_tables",
    "optimizer_trace",
    "parameters",
    "partitions",
    "placement_policies",
    "plugins",
    "processlist",
    "profiling",
    "referential_constraints",
    "resource_groups",
    "routines",
    "runaway_watches",
    "schema_privileges",
    "schemata",
    "sequences",
    "session_status",
    "session_variables",
    "slow_query",
    "statements_summary",
    "statements_summary_evicted",
    "statements_summary_history",
    "statistics",
    "table_constraints",
    "table_privileges",
    "table_storage_stats",
    "tables",
    "tablespaces",
    "tidb_check_constraints",
    "tidb_hot_regions",
    "tidb_hot_regions_history",
    "tidb_index_usage",
    "tidb_indexes",
    "tidb_servers_info",
    "tidb_trx",
    "tiflash_indexes",
    "tiflash_replica",
    "tiflash_segments",
    "tiflash_tables",
    "tikv_region_peers",
    "tikv_region_status",
    "tikv_store_status",
    "triggers",
    "trx_summary",
    "user_attributes",
    "user_privileges",
    "variables_info",
    "views",
];

#[expect(
    clippy::disallowed_methods,
    reason = "unit tests: blocking waits on the test thread are fine"
)]
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cluster_config_meta_matches_go() {
        let cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == TableClusterConfig)
            .unwrap()
            .1;
        let meta = build_table_meta(TableClusterConfig, cols);
        assert_eq!(meta.name.o, "CLUSTER_CONFIG");
        assert_eq!(meta.charset, "utf8mb4");
        assert_eq!(meta.collate, "utf8mb4_bin");
        let cols = meta.columns.as_ref().unwrap();
        let names: Vec<&str> = cols.iter().map(|c| c.name.o.as_str()).collect();
        assert_eq!(names, ["TYPE", "INSTANCE", "KEY", "VALUE"]);
        let key = &cols[2];
        assert_eq!(key.offset, 2);
        assert_eq!(key.field_type.get_type(), mysql::TypeVarchar);
        assert_eq!(key.field_type.get_flen(), 256);
        assert_eq!(key.field_type.get_charset(), "utf8mb4");
        assert_eq!(key.field_type.get_collate(), "utf8mb4_bin");
        let value = &cols[3];
        assert_eq!(value.field_type.get_type(), mysql::TypeLongBlob);
        assert_eq!(value.field_type.get_flen(), UnspecifiedLength);
        assert!(meta.indices.is_none());
        assert!(!meta.pk_is_handle);
    }

    #[test]
    fn non_string_columns_are_binary() {
        let cols = table_cluster_info_cols();
        let start = build_column_info(5, &cols[5]);
        assert_eq!(start.name.o, "START_TIME");
        assert_eq!(start.field_type.get_type(), mysql::TypeDatetime);
        assert_eq!(start.field_type.get_charset(), "binary");
        assert_eq!(start.field_type.get_collate(), "binary");
        let server_id = build_column_info(7, &cols[7]);
        assert_eq!(
            server_id.comment,
            "invalid if the configuration item `enable-global-kill` is set to FALSE"
        );
    }

    #[test]
    fn info_schema_tables_are_virtual() {
        let cols = table_cluster_log_cols();
        let mut meta = build_table_meta(TableClusterLog, &cols);
        meta.id = table_id(TableClusterLog).unwrap();
        let t = create_info_schema_table(Allocators::default(), None, Arc::new(meta)).unwrap();
        assert!(t.type_().is_virtual_table());
        assert_eq!(t.cols().len(), 5);
        assert_eq!(
            t.as_physical_table().unwrap().get_physical_id(),
            InformationSchemaDBID + 48
        );
    }

    /// A full load registers `information_schema` (Go's package `init`) with the defined
    /// tables, resolved case-insensitively; an undefined one is still missing.
    #[test]
    fn full_load_registers_information_schema() {
        let mut builder = crate::new_builder(None, None, crate::new_data());
        futures::executor::block_on(builder.init_with_db_infos(
            Vec::new(),
            Vec::new(),
            Vec::new(),
            1,
        ))
        .unwrap();
        let is = futures::executor::block_on(builder.build(u64::MAX));
        let db = CIStr::new("INFORMATION_SCHEMA");
        let t = is
            .table_by_name_resident(&db, &CIStr::new("cluster_HARDWARE"))
            .unwrap()
            .expect("CLUSTER_HARDWARE is defined");
        assert_eq!(t.meta().id, InformationSchemaDBID + 49);
        assert_eq!(t.meta().dbid, InformationSchemaDBID);
        assert_eq!(t.meta().max_column_id, 6);
        let ids: Vec<i64> = t.meta().columns.iter().flatten().map(|c| c.id).collect();
        assert_eq!(ids, [1, 2, 3, 4, 5, 6]);
        assert!(t.type_().is_virtual_table());
        // All 93 INFORMATION_SCHEMA tables (including `triggers`) are registered; nonexistent tables remain absent.
        let tbls = is
            .table_by_name_resident(&db, &CIStr::new("tables"))
            .unwrap()
            .expect("TABLES is defined");
        assert_eq!(tbls.meta().id, InformationSchemaDBID + 2);
        assert_eq!(tbls.cols().len(), 27);
        let trigs = is
            .table_by_name_resident(&db, &CIStr::new("triggers"))
            .unwrap()
            .expect("TRIGGERS is defined");
        assert_eq!(trigs.meta().id, InformationSchemaDBID + 17);
        assert_eq!(trigs.cols().len(), 22);
        assert!(
            is.table_by_name_resident(&db, &CIStr::new("no_such_table"))
                .map(|t| t.is_none())
                .unwrap_or(true)
        );
    }

    #[test]
    fn core8_tables_meta_and_sharding_info_match_go() {
        let expected = [
            (TableSchemata, InformationSchemaDBID + 1, 6usize),
            (TableTables, InformationSchemaDBID + 2, 27),
            (TableColumns, InformationSchemaDBID + 3, 21),
            (TableStatistics, InformationSchemaDBID + 5, 18),
            (TablePartitions, InformationSchemaDBID + 11, 28),
            (TableKeyColumn, InformationSchemaDBID + 12, 12),
            (TableReferConst, InformationSchemaDBID + 13, 11),
            (TableTiDBIndexes, InformationSchemaDBID + 34, 14),
        ];
        for (name, id, ncols) in expected {
            let cols = &TABLE_NAME_TO_COLUMNS
                .iter()
                .find(|(n, _)| *n == name)
                .unwrap_or_else(|| panic!("missing {name}"))
                .1;
            assert_eq!(cols.len(), ncols, "{name} col count");
            assert_eq!(table_id(name), Some(id), "{name} table id");
            let mut meta = build_table_meta(name, cols);
            meta.id = id;
            let tbl =
                create_info_schema_table(Allocators::default(), None, Arc::new(meta)).unwrap();
            assert!(tbl.type_().is_virtual_table());
            assert_eq!(tbl.cols().len(), ncols);
        }
        // Verify TABLES last 2 columns (TIDB_TABLE_MODE, TIDB_AFFINITY) & TIDB_INDEXES PREDICATE.
        let tcols = tables_cols();
        assert_eq!(tcols[25].name, "TIDB_TABLE_MODE");
        assert_eq!(tcols[26].name, "TIDB_AFFINITY");
        assert_eq!(table_tidb_indexes_cols()[13].name, "PREDICATE");

        // Verify GetShardingInfo matches Go.
        let db_user = CIStr::new("test");
        let db_sys = CIStr::new("information_schema");
        let mut ti = TableInfo::default();
        assert_eq!(get_sharding_info(&db_user, None), None);
        assert_eq!(get_sharding_info(&db_sys, Some(&ti)), None);
        assert_eq!(
            get_sharding_info(&db_user, Some(&ti)),
            Some("NOT_SHARDED".to_owned())
        );
        ti.pk_is_handle = true;
        assert_eq!(
            get_sharding_info(&db_user, Some(&ti)),
            Some("NOT_SHARDED(PK_IS_HANDLE)".to_owned())
        );
        ti.shard_row_id_bits = 4;
        assert_eq!(
            get_sharding_info(&db_user, Some(&ti)),
            Some("SHARD_BITS=4".to_owned())
        );
        ti.auto_random_bits = 5;
        ti.auto_random_range_bits = 64;
        assert_eq!(
            get_sharding_info(&db_user, Some(&ti)),
            Some("PK_AUTO_RANDOM_BITS=5".to_owned())
        );
        ti.auto_random_range_bits = 48;
        assert_eq!(
            get_sharding_info(&db_user, Some(&ti)),
            Some("PK_AUTO_RANDOM_BITS=5, RANGE BITS=48".to_owned())
        );
    }

    #[test]
    fn all_go_information_schema_tables_are_registered_93_of_93() {
        assert_eq!(ALL_GO_INFORMATION_SCHEMA_TABLES.len(), 93);
        assert_eq!(TABLE_NAME_TO_COLUMNS.len(), 93);
        for pair in ALL_GO_INFORMATION_SCHEMA_TABLES.windows(2) {
            assert!(
                pair[0] < pair[1],
                "ALL_GO_INFORMATION_SCHEMA_TABLES must be strictly sorted: {:?}",
                pair
            );
        }
        let mut registered: Vec<String> = TABLE_NAME_TO_COLUMNS
            .iter()
            .map(|(name, _)| name.to_ascii_lowercase())
            .collect();
        registered.sort();
        registered.dedup();
        assert_eq!(
            registered,
            ALL_GO_INFORMATION_SCHEMA_TABLES
                .iter()
                .map(|s| (*s).to_owned())
                .collect::<Vec<_>>()
        );
        for (name, _) in TABLE_NAME_TO_COLUMNS.iter() {
            assert!(
                table_id(name).is_some(),
                "registered table {name} must have an entry in TABLE_ID_MAP"
            );
        }
        assert_eq!(TABLE_ID_MAP.len(), 93);
    }

    #[test]
    fn deadlocks_meta_matches_go() {
        let cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == TableDeadlocks)
            .unwrap()
            .1;
        let mut meta = build_table_meta(TableDeadlocks, cols);
        meta.id = table_id(TableDeadlocks).unwrap();
        assert_eq!(meta.id, InformationSchemaDBID + 72);
        assert_eq!(meta.name.o, "DEADLOCKS");
        let meta_cols = meta.columns.as_ref().unwrap();
        let names: Vec<&str> = meta_cols.iter().map(|c| c.name.o.as_str()).collect();
        assert_eq!(
            names,
            [
                "DEADLOCK_ID",
                "OCCUR_TIME",
                "RETRYABLE",
                "TRY_LOCK_TRX_ID",
                "CURRENT_SQL_DIGEST",
                "CURRENT_SQL_DIGEST_TEXT",
                "KEY",
                "KEY_INFO",
                "TRX_HOLDING_LOCK",
            ]
        );
        assert_eq!(meta_cols[0].field_type.get_type(), mysql::TypeLonglong);
        assert_eq!(meta_cols[0].field_type.get_flen(), 21);
        assert_eq!(meta_cols[0].field_type.get_flag(), mysql::NotNullFlag);
        assert_eq!(meta_cols[1].field_type.get_type(), mysql::TypeTimestamp);
        assert_eq!(meta_cols[1].field_type.get_flen(), 26);
        assert_eq!(meta_cols[1].field_type.get_decimal(), 6);
        assert_eq!(
            meta_cols[3].field_type.get_flag(),
            mysql::NotNullFlag | mysql::UnsignedFlag
        );
        assert_eq!(meta_cols[4].field_type.get_type(), mysql::TypeVarchar);
        assert_eq!(meta_cols[4].field_type.get_flen(), 64);
        assert_eq!(meta_cols[5].field_type.get_type(), mysql::TypeBlob);
        assert_eq!(meta_cols[5].field_type.get_flen(), UnspecifiedLength);
        assert_eq!(
            meta_cols[8].field_type.get_flag(),
            mysql::NotNullFlag | mysql::UnsignedFlag
        );
        let tbl = create_info_schema_table(Allocators::default(), None, Arc::new(meta)).unwrap();
        assert!(tbl.type_().is_virtual_table());

        let cluster_cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == crate::cluster::ClusterTableDeadlocks)
            .unwrap()
            .1;
        let mut cluster_meta =
            build_table_meta(crate::cluster::ClusterTableDeadlocks, cluster_cols);
        cluster_meta.id = table_id(crate::cluster::ClusterTableDeadlocks).unwrap();
        assert_eq!(cluster_meta.id, InformationSchemaDBID + 73);
        assert_eq!(cluster_meta.columns.as_ref().unwrap().len(), 10);
        assert_eq!(cluster_meta.columns.as_ref().unwrap()[0].name.o, "INSTANCE");
        let cluster_tbl =
            create_info_schema_table(Allocators::default(), None, Arc::new(cluster_meta)).unwrap();
        assert!(cluster_tbl.type_().is_cluster_table());
    }

    #[test]
    fn rl1_runtime_local_tables_meta_match_go() {
        let expected = [
            (TableProcesslist, InformationSchemaDBID + 33, 17, false),
            (
                crate::cluster::ClusterTableProcesslist,
                InformationSchemaDBID + 47,
                18,
                true,
            ),
            (
                TableClientErrorsSummaryGlobal,
                InformationSchemaDBID + 67,
                6,
                false,
            ),
            (
                TableClientErrorsSummaryByUser,
                InformationSchemaDBID + 68,
                7,
                false,
            ),
            (
                TableClientErrorsSummaryByHost,
                InformationSchemaDBID + 69,
                7,
                false,
            ),
            (TableMemoryUsage, InformationSchemaDBID + 84, 11, false),
            (
                TableMemoryUsageOpsHistory,
                InformationSchemaDBID + 85,
                12,
                false,
            ),
            (
                crate::cluster::ClusterTableMemoryUsage,
                InformationSchemaDBID + 86,
                12,
                true,
            ),
            (
                crate::cluster::ClusterTableMemoryUsageOpsHistory,
                InformationSchemaDBID + 87,
                13,
                true,
            ),
        ];
        for (name, id, col_cnt, is_cluster) in expected {
            assert_eq!(table_id(name), Some(id), "table_id mismatch for {name}");
            let cols = &TABLE_NAME_TO_COLUMNS
                .iter()
                .find(|(n, _)| *n == name)
                .unwrap_or_else(|| panic!("missing {name} in TABLE_NAME_TO_COLUMNS"))
                .1;
            let mut meta = build_table_meta(name, cols);
            meta.id = id;
            let meta_cols = meta.columns.as_ref().unwrap();
            assert_eq!(meta_cols.len(), col_cnt, "col count mismatch for {name}");
            if is_cluster {
                assert_eq!(meta_cols[0].name.o, "INSTANCE");
            }
            let tbl =
                create_info_schema_table(Allocators::default(), None, Arc::new(meta)).unwrap();
            assert_eq!(tbl.type_().is_cluster_table(), is_cluster);
            assert_eq!(tbl.type_().is_virtual_table(), !is_cluster);
        }
    }

    #[test]
    fn statements_summary_evicted_meta_matches_go() {
        let cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == TableStatementsSummaryEvicted)
            .unwrap()
            .1;
        let mut meta = build_table_meta(TableStatementsSummaryEvicted, cols);
        meta.id = table_id(TableStatementsSummaryEvicted).unwrap();
        assert_eq!(meta.id, InformationSchemaDBID + 75);
        assert_eq!(meta.name.o, "STATEMENTS_SUMMARY_EVICTED");
        let meta_cols = meta.columns.as_ref().unwrap();
        let names: Vec<&str> = meta_cols.iter().map(|c| c.name.o.as_str()).collect();
        assert_eq!(names, ["BEGIN_TIME", "END_TIME", "EVICTED_COUNT"]);
        assert_eq!(meta_cols[0].field_type.get_type(), mysql::TypeTimestamp);
        assert_eq!(meta_cols[0].field_type.get_flen(), 26);
        assert_eq!(meta_cols[1].field_type.get_type(), mysql::TypeTimestamp);
        assert_eq!(meta_cols[1].field_type.get_flen(), 26);
        assert_eq!(meta_cols[2].field_type.get_type(), mysql::TypeLonglong);
        assert_eq!(meta_cols[2].field_type.get_flen(), 21);
        assert_eq!(meta_cols[2].field_type.get_flag(), mysql::NotNullFlag);
        let tbl = create_info_schema_table(Allocators::default(), None, Arc::new(meta)).unwrap();
        assert!(tbl.type_().is_virtual_table());

        let cluster_cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == crate::cluster::ClusterTableStatementsSummaryEvicted)
            .unwrap()
            .1;
        let mut cluster_meta = build_table_meta(
            crate::cluster::ClusterTableStatementsSummaryEvicted,
            cluster_cols,
        );
        cluster_meta.id = table_id(crate::cluster::ClusterTableStatementsSummaryEvicted).unwrap();
        assert_eq!(cluster_meta.id, InformationSchemaDBID + 76);
        assert_eq!(cluster_meta.columns.as_ref().unwrap().len(), 4);
        assert_eq!(cluster_meta.columns.as_ref().unwrap()[0].name.o, "INSTANCE");
        let cluster_tbl =
            create_info_schema_table(Allocators::default(), None, Arc::new(cluster_meta)).unwrap();
        assert!(cluster_tbl.type_().is_cluster_table());
    }

    #[test]
    fn rl3_trx_tables_meta_match_go() {
        let expected = [
            (TableTiDBTrx, InformationSchemaDBID + 70, 14, false),
            (
                crate::cluster::ClusterTableTiDBTrx,
                InformationSchemaDBID + 71,
                15,
                true,
            ),
            (TableTrxSummary, InformationSchemaDBID + 80, 2, false),
            (
                crate::cluster::ClusterTableTrxSummary,
                InformationSchemaDBID + 81,
                3,
                true,
            ),
        ];
        for (name, id, col_cnt, is_cluster) in expected {
            assert_eq!(table_id(name), Some(id), "table_id mismatch for {name}");
            let cols = &TABLE_NAME_TO_COLUMNS
                .iter()
                .find(|(n, _)| *n == name)
                .unwrap_or_else(|| panic!("missing {name} in TABLE_NAME_TO_COLUMNS"))
                .1;
            let mut meta = build_table_meta(name, cols);
            meta.id = id;
            let meta_cols = meta.columns.as_ref().unwrap();
            assert_eq!(meta_cols.len(), col_cnt, "col count mismatch for {name}");
            if is_cluster {
                assert_eq!(meta_cols[0].name.o, "INSTANCE");
            }
            let tbl =
                create_info_schema_table(Allocators::default(), None, Arc::new(meta)).unwrap();
            assert_eq!(tbl.type_().is_cluster_table(), is_cluster);
            assert_eq!(tbl.type_().is_virtual_table(), !is_cluster);
        }
    }

    #[test]
    fn ddl_jobs_meta_matches_go() {
        let cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == TableDDLJobs)
            .unwrap()
            .1;
        let mut meta = build_table_meta(TableDDLJobs, cols);
        meta.id = table_id(TableDDLJobs).unwrap();
        assert_eq!(meta.id, InformationSchemaDBID + 57);
        assert_eq!(meta.name.o, "DDL_JOBS");
        let meta_cols = meta.columns.as_ref().unwrap();
        let names: Vec<&str> = meta_cols.iter().map(|c| c.name.o.as_str()).collect();
        assert_eq!(
            names,
            [
                "JOB_ID",
                "DB_NAME",
                "TABLE_NAME",
                "JOB_TYPE",
                "SCHEMA_STATE",
                "SCHEMA_ID",
                "TABLE_ID",
                "ROW_COUNT",
                "CREATE_TIME",
                "START_TIME",
                "END_TIME",
                "STATE",
                "QUERY",
            ]
        );
        for idx in [8usize, 9, 10] {
            assert_eq!(meta_cols[idx].field_type.get_type(), mysql::TypeDatetime);
            assert_eq!(meta_cols[idx].field_type.get_flen(), 26);
            assert_eq!(meta_cols[idx].field_type.get_decimal(), 6);
        }
        assert_eq!(meta_cols[12].field_type.get_type(), mysql::TypeBlob);
        assert_eq!(meta_cols[12].field_type.get_flen(), UnspecifiedLength);
        let tbl = create_info_schema_table(Allocators::default(), None, Arc::new(meta)).unwrap();
        assert!(tbl.type_().is_virtual_table());
    }

    #[test]
    fn runaway_watches_meta_matches_go() {
        let cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == TableRunawayWatches)
            .unwrap()
            .1;
        let mut meta = build_table_meta(TableRunawayWatches, cols);
        meta.id = table_id(TableRunawayWatches).unwrap();
        assert_eq!(meta.id, InformationSchemaDBID + 89);
        assert_eq!(meta.name.o, "RUNAWAY_WATCHES");
        let meta_cols = meta.columns.as_ref().unwrap();
        let names: Vec<&str> = meta_cols.iter().map(|c| c.name.o.as_str()).collect();
        assert_eq!(
            names,
            [
                "ID",
                "RESOURCE_GROUP_NAME",
                "START_TIME",
                "END_TIME",
                "WATCH",
                "WATCH_TEXT",
                "SOURCE",
                "ACTION",
                "RULE",
            ]
        );
        assert_eq!(meta_cols[0].field_type.get_type(), mysql::TypeLonglong);
        assert_eq!(meta_cols[0].field_type.get_flag(), mysql::NotNullFlag);
        assert_eq!(meta_cols[1].field_type.get_flen(), 32);
        assert_eq!(meta_cols[3].field_type.get_flag(), 0);
        assert_eq!(meta_cols[4].field_type.get_flen(), 12);
        assert_eq!(meta_cols[5].field_type.get_type(), mysql::TypeBlob);
        assert_eq!(meta_cols[6].field_type.get_flen(), 128);
        assert_eq!(meta_cols[7].field_type.get_flen(), 12);
        assert_eq!(meta_cols[8].field_type.get_flen(), 128);
        let tbl = create_info_schema_table(Allocators::default(), None, Arc::new(meta)).unwrap();
        assert!(tbl.type_().is_virtual_table());
    }

    #[test]
    fn csd1_servers_info_and_metric_tables_meta_match_go() {
        let srv_cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == TableTiDBServersInfo)
            .unwrap()
            .1;
        let mut srv_meta = build_table_meta(TableTiDBServersInfo, srv_cols);
        srv_meta.id = table_id(TableTiDBServersInfo).unwrap();
        assert_eq!(srv_meta.id, InformationSchemaDBID + 41);
        let srv_names: Vec<&str> = srv_meta
            .columns
            .as_ref()
            .unwrap()
            .iter()
            .map(|c| c.name.o.as_str())
            .collect();
        assert_eq!(
            srv_names,
            [
                "DDL_ID",
                "IP",
                "PORT",
                "STATUS_PORT",
                "LEASE",
                "VERSION",
                "GIT_HASH",
                "LABELS",
            ]
        );
        assert_eq!(
            srv_meta.columns.as_ref().unwrap()[2].field_type.get_type(),
            mysql::TypeLonglong
        );
        assert_eq!(
            srv_meta.columns.as_ref().unwrap()[7].field_type.get_flen(),
            128
        );
        let srv_tbl =
            create_info_schema_table(Allocators::default(), None, Arc::new(srv_meta)).unwrap();
        assert!(srv_tbl.type_().is_virtual_table());

        let metric_cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == TableMetricTables)
            .unwrap()
            .1;
        let mut metric_meta = build_table_meta(TableMetricTables, metric_cols);
        metric_meta.id = table_id(TableMetricTables).unwrap();
        assert_eq!(metric_meta.id, InformationSchemaDBID + 54);
        let metric_names: Vec<&str> = metric_meta
            .columns
            .as_ref()
            .unwrap()
            .iter()
            .map(|c| c.name.o.as_str())
            .collect();
        assert_eq!(
            metric_names,
            ["TABLE_NAME", "PROMQL", "LABELS", "QUANTILE", "COMMENT"]
        );
        assert_eq!(
            metric_meta.columns.as_ref().unwrap()[3]
                .field_type
                .get_type(),
            mysql::TypeDouble
        );
        assert_eq!(
            metric_meta.columns.as_ref().unwrap()[4]
                .field_type
                .get_flen(),
            256
        );
        let metric_tbl =
            create_info_schema_table(Allocators::default(), None, Arc::new(metric_meta)).unwrap();
        assert!(metric_tbl.type_().is_virtual_table());
    }

    #[test]
    fn csd5_lock_waits_and_tiflash_tables_meta_match_go() {
        for (name, want_id, want_cols) in [
            (TableDataLockWaits, InformationSchemaDBID + 74, 6usize),
            (TableTiFlashTables, InformationSchemaDBID + 64, 54usize),
            (TableTiFlashSegments, InformationSchemaDBID + 65, 32usize),
            (TableTiFlashIndexes, InformationSchemaDBID + 95, 14usize),
        ] {
            let cols = &TABLE_NAME_TO_COLUMNS
                .iter()
                .find(|(n, _)| *n == name)
                .unwrap()
                .1;
            let mut meta = build_table_meta(name, cols);
            meta.id = table_id(name).unwrap();
            assert_eq!(meta.id, want_id, "table {name}");
            assert_eq!(
                meta.columns.as_ref().unwrap().len(),
                want_cols,
                "table {name}"
            );
            let tbl =
                create_info_schema_table(Allocators::default(), None, Arc::new(meta)).unwrap();
            assert!(tbl.type_().is_virtual_table());
        }
    }

    #[test]
    fn csd2a_tikv_store_and_region_status_meta_match_go() {
        let store_cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == TableTiKVStoreStatus)
            .unwrap()
            .1;
        let mut store_meta = build_table_meta(TableTiKVStoreStatus, store_cols);
        store_meta.id = table_id(TableTiKVStoreStatus).unwrap();
        assert_eq!(store_meta.id, InformationSchemaDBID + 37);
        assert_eq!(store_meta.columns.as_ref().unwrap().len(), 19);
        assert_eq!(
            store_meta.columns.as_ref().unwrap()[4]
                .field_type
                .get_type(),
            mysql::TypeJSON
        );
        assert_eq!(
            store_meta.columns.as_ref().unwrap()[16]
                .field_type
                .get_type(),
            mysql::TypeDatetime
        );
        let store_tbl =
            create_info_schema_table(Allocators::default(), None, Arc::new(store_meta)).unwrap();
        assert!(store_tbl.type_().is_virtual_table());

        let reg_cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == TableTiKVRegionStatus)
            .unwrap()
            .1;
        let mut reg_meta = build_table_meta(TableTiKVRegionStatus, reg_cols);
        reg_meta.id = table_id(TableTiKVRegionStatus).unwrap();
        assert_eq!(reg_meta.id, InformationSchemaDBID + 39);
        let rcols = reg_meta.columns.as_ref().unwrap();
        assert_eq!(rcols.len(), 20);
        assert_eq!(rcols[1].field_type.get_type(), mysql::TypeBlob);
        assert_eq!(rcols[6].field_type.get_flag(), mysql::NotNullFlag);
        assert_eq!(rcols[9].field_type.get_flag(), mysql::NotNullFlag);
        assert_eq!(rcols[19].name.o, "REPLICATIONSTATUS_STATEID");
        let reg_tbl =
            create_info_schema_table(Allocators::default(), None, Arc::new(reg_meta)).unwrap();
        assert!(reg_tbl.type_().is_virtual_table());
    }

    #[test]
    fn csd4_hot_regions_meta_match_go() {
        let hot_cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == TableTiDBHotRegions)
            .unwrap()
            .1;
        let mut hot_meta = build_table_meta(TableTiDBHotRegions, hot_cols);
        hot_meta.id = table_id(TableTiDBHotRegions).unwrap();
        assert_eq!(hot_meta.id, InformationSchemaDBID + 36);
        assert_eq!(hot_meta.columns.as_ref().unwrap().len(), 10);
        assert_eq!(hot_meta.columns.as_ref().unwrap()[9].name.o, "FLOW_BYTES");
        let hot_tbl =
            create_info_schema_table(Allocators::default(), None, Arc::new(hot_meta)).unwrap();
        assert!(hot_tbl.type_().is_virtual_table());

        let hist_cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == TableTiDBHotRegionsHistory)
            .unwrap()
            .1;
        let mut hist_meta = build_table_meta(TableTiDBHotRegionsHistory, hist_cols);
        hist_meta.id = table_id(TableTiDBHotRegionsHistory).unwrap();
        assert_eq!(hist_meta.id, InformationSchemaDBID + 78);
        let hcols = hist_meta.columns.as_ref().unwrap();
        assert_eq!(hcols.len(), 16);
        assert_eq!(hcols[0].field_type.get_type(), mysql::TypeTimestamp);
        assert_eq!(hcols[0].field_type.get_decimal(), 6);
        assert_eq!(hcols[9].field_type.get_flag(), mysql::NotNullFlag);
        assert_eq!(hcols[10].field_type.get_flag(), mysql::NotNullFlag);
        assert_eq!(hcols[13].field_type.get_type(), mysql::TypeDouble);
        let hist_tbl =
            create_info_schema_table(Allocators::default(), None, Arc::new(hist_meta)).unwrap();
        assert!(hist_tbl.type_().is_virtual_table());
    }

    #[test]
    fn csd2b_tikv_region_peers_and_table_storage_stats_meta_match_go() {
        let peers_cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == TableTiKVRegionPeers)
            .unwrap()
            .1;
        let mut peers_meta = build_table_meta(TableTiKVRegionPeers, peers_cols);
        peers_meta.id = table_id(TableTiKVRegionPeers).unwrap();
        assert_eq!(peers_meta.id, InformationSchemaDBID + 40);
        let pcols = peers_meta.columns.as_ref().unwrap();
        assert_eq!(pcols.len(), 7);
        assert_eq!(pcols[0].name.o, "REGION_ID");
        assert_eq!(pcols[3].field_type.get_flag(), mysql::NotNullFlag);
        assert_eq!(pcols[4].field_type.get_flag(), mysql::NotNullFlag);
        assert_eq!(pcols[5].field_type.get_flen(), 10);
        assert_eq!(pcols[6].name.o, "DOWN_SECONDS");
        let peers_tbl =
            create_info_schema_table(Allocators::default(), None, Arc::new(peers_meta)).unwrap();
        assert!(peers_tbl.type_().is_virtual_table());

        let stats_cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == TableStorageStats)
            .unwrap()
            .1;
        let mut stats_meta = build_table_meta(TableStorageStats, stats_cols);
        stats_meta.id = table_id(TableStorageStats).unwrap();
        assert_eq!(stats_meta.id, InformationSchemaDBID + 63);
        let scols = stats_meta.columns.as_ref().unwrap();
        assert_eq!(scols.len(), 8);
        assert_eq!(scols[0].name.o, "TABLE_SCHEMA");
        assert_eq!(scols[6].name.o, "TABLE_SIZE");
        assert!(scols[6].comment.ends_with("1MB "));
        assert_eq!(scols[7].name.o, "TABLE_KEYS");
        let stats_tbl =
            create_info_schema_table(Allocators::default(), None, Arc::new(stats_meta)).unwrap();
        assert!(stats_tbl.type_().is_virtual_table());
    }

    #[test]
    fn csd3_analyze_attributes_resource_groups_meta_match_go() {
        for (name, expected_id, expected_cols, _lower) in [
            (
                TableAnalyzeStatus,
                InformationSchemaDBID + 38,
                14,
                "analyze_status",
            ),
            (TableAttributes, InformationSchemaDBID + 77, 4, "attributes"),
            (
                TableResourceGroups,
                InformationSchemaDBID + 88,
                6,
                "resource_groups",
            ),
        ] {
            let cols = &TABLE_NAME_TO_COLUMNS
                .iter()
                .find(|(n, _)| *n == name)
                .unwrap()
                .1;
            let mut meta = build_table_meta(name, cols);
            meta.id = table_id(name).unwrap();
            assert_eq!(meta.id, expected_id);
            assert_eq!(meta.columns.as_ref().unwrap().len(), expected_cols);
            let tbl =
                create_info_schema_table(Allocators::default(), None, Arc::new(meta)).unwrap();
            assert!(tbl.type_().is_virtual_table());
        }
    }

    #[test]
    fn csd8a_slow_query_and_tiflash_replica_meta_match_go() {
        let slow_cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == TableSlowQuery)
            .unwrap()
            .1;
        assert_eq!(slow_cols.len(), 84);
        let mut slow_meta = build_table_meta(TableSlowQuery, slow_cols);
        slow_meta.id = table_id(TableSlowQuery).unwrap();
        assert_eq!(slow_meta.id, InformationSchemaDBID + 35);
        assert!(!slow_meta.is_common_handle);
        let slow_tbl =
            create_info_schema_table(Allocators::default(), None, Arc::new(slow_meta)).unwrap();
        assert!(slow_tbl.type_().is_virtual_table());

        let cslow_cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == crate::cluster::ClusterTableSlowLog)
            .unwrap()
            .1;
        assert_eq!(cslow_cols.len(), 85);
        let mut cslow_meta = build_table_meta(crate::cluster::ClusterTableSlowLog, cslow_cols);
        cslow_meta.id = table_id(crate::cluster::ClusterTableSlowLog).unwrap();
        assert_eq!(cslow_meta.id, InformationSchemaDBID + 46);
        assert_eq!(cslow_meta.columns.as_ref().unwrap()[0].name.o, "INSTANCE");
        assert_eq!(cslow_meta.columns.as_ref().unwrap()[1].name.o, "Time");
        assert!(cslow_meta.is_common_handle);
        assert_eq!(cslow_meta.common_handle_version, 1);
        let pk_idx = &cslow_meta.indices.as_ref().unwrap()[0];
        assert!(pk_idx.primary);
        assert_eq!(pk_idx.columns.as_ref().unwrap()[0].name.o, "Time");
        assert_eq!(pk_idx.columns.as_ref().unwrap()[0].offset, 1);
        let cslow_tbl =
            create_info_schema_table(Allocators::default(), None, Arc::new(cslow_meta)).unwrap();
        assert!(cslow_tbl.type_().is_cluster_table());

        let tfr_cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == TableTiFlashReplica)
            .unwrap()
            .1;
        let mut tfr_meta = build_table_meta(TableTiFlashReplica, tfr_cols);
        tfr_meta.id = table_id(TableTiFlashReplica).unwrap();
        assert_eq!(tfr_meta.id, InformationSchemaDBID + 45);
        let tfr_names: Vec<&str> = tfr_meta
            .columns
            .as_ref()
            .unwrap()
            .iter()
            .map(|c| c.name.o.as_str())
            .collect();
        assert_eq!(
            tfr_names,
            [
                "TABLE_SCHEMA",
                "TABLE_NAME",
                "TABLE_ID",
                "REPLICA_COUNT",
                "LOCATION_LABELS",
                "AVAILABLE",
                "PROGRESS",
            ]
        );
        let tfr_tbl =
            create_info_schema_table(Allocators::default(), None, Arc::new(tfr_meta)).unwrap();
        assert!(tfr_tbl.type_().is_cluster_table());
    }

    #[test]
    fn d1215_p4_inspection_tables_meta_match_go() {
        for (name, expected_id, expected_cols, _lower) in [
            (
                TableInspectionResult,
                InformationSchemaDBID + 51,
                9usize,
                "inspection_result",
            ),
            (
                TableInspectionSummary,
                InformationSchemaDBID + 55,
                9usize,
                "inspection_summary",
            ),
            (
                TableInspectionRules,
                InformationSchemaDBID + 56,
                3usize,
                "inspection_rules",
            ),
        ] {
            let cols = &TABLE_NAME_TO_COLUMNS
                .iter()
                .find(|(n, _)| *n == name)
                .unwrap()
                .1;
            let mut meta = build_table_meta(name, cols);
            meta.id = table_id(name).unwrap();
            assert_eq!(meta.id, expected_id, "{name} table id");
            let meta_cols = meta.columns.as_ref().unwrap();
            assert_eq!(meta_cols.len(), expected_cols, "{name} col count");
            let tbl =
                create_info_schema_table(Allocators::default(), None, Arc::new(meta)).unwrap();
            assert!(tbl.type_().is_virtual_table());
        }

        let summary_cols = &TABLE_NAME_TO_COLUMNS
            .iter()
            .find(|(n, _)| *n == TableInspectionSummary)
            .unwrap()
            .1;
        let summary_meta = build_table_meta(TableInspectionSummary, summary_cols);
        let scols = summary_meta.columns.as_ref().unwrap();
        let snames: Vec<&str> = scols.iter().map(|c| c.name.o.as_str()).collect();
        assert_eq!(
            snames,
            [
                "RULE",
                "INSTANCE",
                "METRICS_NAME",
                "LABEL",
                "QUANTILE",
                "AVG_VALUE",
                "MIN_VALUE",
                "MAX_VALUE",
                "COMMENT",
            ]
        );
        assert_eq!(scols[4].field_type.get_type(), mysql::TypeDouble);
        assert_eq!(scols[4].field_type.get_decimal(), 0);
        for col in &scols[5..=7] {
            assert_eq!(col.field_type.get_type(), mysql::TypeDouble);
            assert_eq!(col.field_type.get_decimal(), 6);
        }
    }

    #[test]
    fn d066_remaining_15_information_schema_tables_match_go() {
        let cases: &[(&str, i64, usize, bool)] = &[
            (tableColumnStatistics, InformationSchemaDBID + 4, 4, false),
            (tableFiles, InformationSchemaDBID + 8, 38, false),
            (TableSessionVar, InformationSchemaDBID + 14, 2, false),
            (tablePlugins, InformationSchemaDBID + 15, 11, false),
            (tableTriggers, InformationSchemaDBID + 17, 22, false),
            (tableRoutines, InformationSchemaDBID + 24, 31, false),
            (tableParameters, InformationSchemaDBID + 25, 16, false),
            (tableEvents, InformationSchemaDBID + 26, 24, false),
            (tableGlobalStatus, InformationSchemaDBID + 27, 2, false),
            (tableGlobalVariables, InformationSchemaDBID + 28, 2, false),
            (tableSessionStatus, InformationSchemaDBID + 29, 2, false),
            (tableOptimizerTrace, InformationSchemaDBID + 30, 4, false),
            (tableTableSpaces, InformationSchemaDBID + 31, 9, false),
            (TableTiDBIndexUsage, InformationSchemaDBID + 93, 14, false),
            (
                crate::cluster::ClusterTableTiDBIndexUsage,
                InformationSchemaDBID + 94,
                15,
                true,
            ),
        ];
        for &(name, expected_id, expected_cols, is_cluster) in cases {
            let cols = &TABLE_NAME_TO_COLUMNS
                .iter()
                .find(|(n, _)| *n == name)
                .unwrap_or_else(|| panic!("missing {name}"))
                .1;
            let mut meta = build_table_meta(name, cols);
            meta.id = table_id(name).unwrap();
            assert_eq!(meta.id, expected_id, "{name} id");
            assert_eq!(
                meta.columns.as_ref().unwrap().len(),
                expected_cols,
                "{name} column count"
            );
            let tbl =
                create_info_schema_table(Allocators::default(), None, Arc::new(meta)).unwrap();
            assert_eq!(tbl.type_().is_cluster_table(), is_cluster, "{name} type");
            if is_cluster {
                assert_eq!(
                    tbl.cols()[0].name.o,
                    crate::metadef::ClusterTableInstanceColumnName
                );
            }
            let is_tbl = tbl.as_any().downcast_ref::<infoschemaTable>().unwrap();
            let mut visited = 0usize;
            is_tbl
                .iter_records(|_| {
                    visited += 1;
                    Ok(true)
                })
                .unwrap();
            assert_eq!(visited, 0);
        }
        assert_eq!(EMPTY_INFORMATION_SCHEMA_TABLES.len(), 12);
        assert!(is_empty_information_schema_table("triggers"));
        assert!(is_empty_information_schema_table("TABLESPACES"));
        assert!(!is_empty_information_schema_table("session_variables"));
        assert!(!is_empty_information_schema_table("tidb_index_usage"));
    }

    #[test]
    fn d066_dummy_virtual_table_and_session_vars_match_go() {
        let vt = DummyVirtualTable::default();
        assert!(vt.cols().is_empty());
        assert!(vt.visible_cols().is_empty());
        assert!(vt.hidden_cols().is_empty());
        assert!(vt.writable_cols().is_empty());
        assert!(vt.deletable_cols().is_empty());
        assert!(vt.full_hidden_cols_and_visible_cols().is_empty());
        assert!(vt.indices().is_empty());
        assert!(vt.deletable_indices().is_empty());
        assert!(vt.record_prefix().is_empty());
        assert!(vt.index_prefix().is_empty());
        assert_eq!(vt.allocators().allocs.len(), 0);
        assert_eq!(vt.meta().id, 0);
        assert_eq!(vt.get_physical_id(), 0);
        assert!(vt.type_().is_virtual_table());
        assert!(vt.get_partitioned_table().is_none());

        struct TestGlobalVarAccessor;
        impl tidb_sessionctx::variable::session::GlobalVarAccessor for TestGlobalVarAccessor {
            fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
                Ok(tidb_sessionctx::variable::get_sys_var(name)
                    .map(|sv| sv.value.clone())
                    .unwrap_or_default())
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

        assert!(!sys_var_hidden_for_sem(false, "hostname"));
        let prev_ext_ts = tidb_sessionctx::variable::hook_state::GetExternalTimestamp
            .read()
            .clone();
        *tidb_sessionctx::variable::hook_state::GetExternalTimestamp.write() =
            Some(Arc::new(|| Ok(0)));
        let mut sv =
            tidb_sessionctx::variable::session::SessionVars::new(Box::new(TestGlobalVarAccessor));
        let rows = get_data_from_session_variables(&mut sv, true).unwrap();
        *tidb_sessionctx::variable::hook_state::GetExternalTimestamp.write() = prev_ext_ts;
        assert!(rows.len() > 100);
        assert!(rows.iter().any(|r| {
            r.len() == 2
                && String::from_utf8_lossy(r[0].get_bytes()) == "autocommit"
                && String::from_utf8_lossy(r[1].get_bytes()) == "ON"
        }));
    }

    #[test]
    fn d066_session_connect_attrs_ordering_and_same_account_filter() {
        use std::collections::HashMap;
        use tidb_parser::auth::UserIdentity;
        use tidb_sessionctx::session_mgr::SessionManager;

        struct FakeSm;
        impl SessionManager for FakeSm {
            fn show_process_list(
                &self,
            ) -> HashMap<u64, Arc<tidb_sessionctx::session_mgr::ProcessInfo>> {
                HashMap::new()
            }
            fn get_process_info(
                &self,
                _id: u64,
            ) -> Option<Arc<tidb_sessionctx::session_mgr::ProcessInfo>> {
                None
            }
            fn kill(
                &self,
                _connection_id: u64,
                _query: bool,
                _max_execution_time_exceeded: bool,
                _runaway: bool,
            ) {
            }
            fn kill_all_connections(&self) {}
            fn server_id(&self) -> u64 {
                1
            }
            fn get_con_attrs(
                &self,
                user: Option<&UserIdentity>,
            ) -> HashMap<u64, HashMap<String, String>> {
                let mut m = HashMap::new();
                if user.is_none() || user.is_some_and(|u| u.username == "alice") {
                    m.insert(
                        20,
                        HashMap::from([
                            ("z_key".to_owned(), "z_val".to_owned()),
                            ("a_key".to_owned(), "a_val".to_owned()),
                        ]),
                    );
                }
                if user.is_none() || user.is_some_and(|u| u.username == "bob") {
                    m.insert(
                        10,
                        HashMap::from([("_client_name".to_owned(), "mysql".to_owned())]),
                    );
                }
                m
            }
        }

        // None SessionManager returns empty rows.
        assert!(
            get_data_from_session_connect_attrs(None, None, false)
                .unwrap()
                .is_empty()
        );

        let alice = UserIdentity {
            username: "alice".to_owned(),
            hostname: "%".to_owned(),
            ..UserIdentity::default()
        };
        let sm = FakeSm;

        // same_account = false returns all connections sorted by PID asc, then key asc with 0-based ordinal.
        let all = get_data_from_session_connect_attrs(Some(&sm), Some(&alice), false).unwrap();
        assert_eq!(all.len(), 3);
        assert_eq!(all[0][0].get_uint64(), 10);
        assert_eq!(all[0][1].get_bytes(), b"_client_name");
        assert_eq!(all[0][2].get_bytes(), b"mysql");
        assert_eq!(all[0][3].get_int64(), 0);
        assert_eq!(all[1][0].get_uint64(), 20);
        assert_eq!(all[1][1].get_bytes(), b"a_key");
        assert_eq!(all[1][2].get_bytes(), b"a_val");
        assert_eq!(all[1][3].get_int64(), 0);
        assert_eq!(all[2][0].get_uint64(), 20);
        assert_eq!(all[2][1].get_bytes(), b"z_key");
        assert_eq!(all[2][2].get_bytes(), b"z_val");
        assert_eq!(all[2][3].get_int64(), 1);

        // same_account = true filters by current user.
        let mine = get_data_from_session_connect_attrs(Some(&sm), Some(&alice), true).unwrap();
        assert_eq!(mine.len(), 2);
        assert!(mine.iter().all(|r| r[0].get_uint64() == 20));
    }
}
