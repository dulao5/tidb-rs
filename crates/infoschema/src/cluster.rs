//! go-file: pkg/infoschema/cluster.go
//!
//! Cluster-table coprocessor routing classification (`AllTiDB` vs `DDLOwner`).

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use crate::memtables;

/// Table name of `information_schema.tiflash_replica` (routed to the DDL owner node).
pub const TABLE_TI_FLASH_REPLICA: &str = "TIFLASH_REPLICA";

/// ClusterTableSlowLog is the string constant of cluster slow query memory table.
pub const ClusterTableSlowLog: &str = "CLUSTER_SLOW_QUERY";
pub const ClusterTableProcesslist: &str = "CLUSTER_PROCESSLIST";
/// ClusterTableStatementsSummary is the string constant of cluster statement summary table.
pub const ClusterTableStatementsSummary: &str = "CLUSTER_STATEMENTS_SUMMARY";
/// ClusterTableStatementsSummaryHistory is the string constant of cluster statement summary history table.
pub const ClusterTableStatementsSummaryHistory: &str = "CLUSTER_STATEMENTS_SUMMARY_HISTORY";
/// ClusterTableStatementsSummaryEvicted is the string constant of cluster statement summary evict table.
pub const ClusterTableStatementsSummaryEvicted: &str = "CLUSTER_STATEMENTS_SUMMARY_EVICTED";
/// ClusterTableTiDBTrx is the string constant of cluster transaction running table.
pub const ClusterTableTiDBTrx: &str = "CLUSTER_TIDB_TRX";
/// ClusterTableDeadlocks is the string constant of cluster dead lock table.
pub const ClusterTableDeadlocks: &str = "CLUSTER_DEADLOCKS";
/// ClusterTableDeadlocks is the string constant of cluster transaction summary table.
pub const ClusterTableTrxSummary: &str = "CLUSTER_TRX_SUMMARY";
/// ClusterTableMemoryUsage is the memory usage status of tidb cluster.
pub const ClusterTableMemoryUsage: &str = "CLUSTER_MEMORY_USAGE";
/// ClusterTableMemoryUsageOpsHistory is the memory control operators history of tidb cluster.
pub const ClusterTableMemoryUsageOpsHistory: &str = "CLUSTER_MEMORY_USAGE_OPS_HISTORY";
/// ClusterTableTiDBIndexUsage is a table to show the usage stats of indexes across the whole cluster.
pub const ClusterTableTiDBIndexUsage: &str = "CLUSTER_TIDB_INDEX_USAGE";

/// memTableToAllTiDBClusterTables means add memory table to cluster table that will send cop
/// request to all TiDB nodes. In Go's source order (a map in Go: M-MAPORDER).
const MEM_TABLE_TO_ALL_TIDB_CLUSTER_TABLES: &[(&str, &str)] = &[
    (memtables::TableSlowQuery, ClusterTableSlowLog),
    (memtables::TableProcesslist, ClusterTableProcesslist),
    (
        memtables::TableStatementsSummary,
        ClusterTableStatementsSummary,
    ),
    (
        memtables::TableStatementsSummaryHistory,
        ClusterTableStatementsSummaryHistory,
    ),
    (
        memtables::TableStatementsSummaryEvicted,
        ClusterTableStatementsSummaryEvicted,
    ),
    (memtables::TableTiDBTrx, ClusterTableTiDBTrx),
    (memtables::TableDeadlocks, ClusterTableDeadlocks),
    (memtables::TableTrxSummary, ClusterTableTrxSummary),
    (memtables::TableMemoryUsage, ClusterTableMemoryUsage),
    (
        memtables::TableMemoryUsageOpsHistory,
        ClusterTableMemoryUsageOpsHistory,
    ),
    (memtables::TableTiDBIndexUsage, ClusterTableTiDBIndexUsage),
];

/// memTableToDDLOwnerClusterTables means add memory table to cluster table that will send cop
/// request to DDL owner node.
const MEM_TABLE_TO_DDL_OWNER_CLUSTER_TABLES: &[(&str, &str)] =
    &[(TABLE_TI_FLASH_REPLICA, TABLE_TI_FLASH_REPLICA)];

/// Destination that cluster-table coprocessor requests are sent to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClusterTableCopDestination {
    /// Used by `CLUSTER_*` tables: send coprocessor requests to all TiDB nodes.
    AllTiDB,
    /// Used by `TIFLASH_REPLICA`: send the coprocessor request only to the DDL owner node.
    DDLOwner,
}

/// Returns the coprocessor destination for a cluster table name (case-insensitive, matching
/// Go `memTableToDDLOwnerClusterTables[strings.ToUpper(tableName)]`).
// go: GetClusterTableCopDestination L1
pub fn get_cluster_table_cop_destination(table_name: &str) -> ClusterTableCopDestination {
    if table_name.eq_ignore_ascii_case(TABLE_TI_FLASH_REPLICA) {
        ClusterTableCopDestination::DDLOwner
    } else {
        ClusterTableCopDestination::AllTiDB
    }
}

/// The package `init` of `cluster.go`: adds a cluster table (the memory table's columns after
/// an `INSTANCE` column) to `tableNameToColumns` for each memory table of
/// `memTableToAllTiDBClusterTables` that is defined.
// go: pkg/infoschema/cluster.go init L1
pub(crate) fn init(table_name_to_columns: &mut Vec<(&'static str, Vec<memtables::columnInfo>)>) {
    let addr_col = memtables::columnInfo {
        name: crate::metadef::ClusterTableInstanceColumnName,
        tp: tidb_base::mysql::TypeVarchar,
        size: 64,
        ..memtables::columnInfo::default()
    };
    for (mem_table_name, cluster_mem_table_name) in MEM_TABLE_TO_ALL_TIDB_CLUSTER_TABLES {
        let mem_table_cols = table_name_to_columns
            .iter()
            .find(|(n, _)| n == mem_table_name)
            .map(|(_, c)| c.clone())
            .unwrap_or_default();
        if mem_table_cols.is_empty() {
            continue;
        }
        let mut cols = Vec::with_capacity(mem_table_cols.len() + 1);
        cols.push(addr_col.clone());
        cols.extend(mem_table_cols);
        table_name_to_columns.push((cluster_mem_table_name, cols));
    }
}

/// IsClusterTableByName used to check whether the table is a cluster memory table.
// go: IsClusterTableByName L1
pub fn is_cluster_table_by_name(db_name: &str, table_name: &str) -> bool {
    let db_name = db_name.to_uppercase();
    if db_name == crate::metadef::InformationSchemaName.o
        || db_name == crate::metadef::PerformanceSchemaName.o
    {
        let table_name = table_name.to_uppercase();
        for (_, name) in MEM_TABLE_TO_ALL_TIDB_CLUSTER_TABLES {
            if name.to_uppercase() == table_name {
                return true;
            }
        }
        for (_, name) in MEM_TABLE_TO_DDL_OWNER_CLUSTER_TABLES {
            if name.to_uppercase() == table_name {
                return true;
            }
        }
    }
    false
}

/// Formats `host` and `port` in Go's `net.JoinHostPort` syntax (`[host]:port` for IPv6 literals,
/// `host:port` otherwise).
// glue: Go net.JoinHostPort helper used by GetInstanceAddr
pub fn join_host_port(host: &str, port: u64) -> String {
    if host.contains(':') && !(host.starts_with('[') && host.ends_with(']')) {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// Prepends `addr` (the `INSTANCE` column from `GetInstanceAddr`) to every row of a cluster
/// memory table (`pkg/infoschema/cluster.go:135-148`).
// go: AppendHostInfoToRows L2 (caller resolves GetInstanceAddr string, N2)
pub fn append_host_info_to_rows(
    addr: &str,
    mut rows: Vec<Vec<tidb_types::datum::Datum>>,
) -> Vec<Vec<tidb_types::datum::Datum>> {
    for row in &mut rows {
        let mut out = Vec::with_capacity(row.len() + 1);
        out.push(tidb_types::datum::new_string_datum(addr));
        out.append(row);
        *row = out;
    }
    rows
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cluster_table_by_name_matches_go() {
        assert!(is_cluster_table_by_name(
            "information_schema",
            "cluster_slow_query"
        ));
        assert!(is_cluster_table_by_name(
            "PERFORMANCE_SCHEMA",
            "TIFLASH_REPLICA"
        ));
        assert!(!is_cluster_table_by_name(
            "information_schema",
            "CLUSTER_CONFIG"
        ));
        assert!(!is_cluster_table_by_name("test", "cluster_slow_query"));
    }

    #[test]
    fn cluster_table_cop_destination_matches_go() {
        assert_eq!(
            get_cluster_table_cop_destination("tiflash_replica"),
            ClusterTableCopDestination::DDLOwner
        );
        assert_eq!(
            get_cluster_table_cop_destination("TIFLASH_REPLICA"),
            ClusterTableCopDestination::DDLOwner
        );
        assert_eq!(
            get_cluster_table_cop_destination("CLUSTER_PROCESSLIST"),
            ClusterTableCopDestination::AllTiDB
        );
        assert_eq!(
            get_cluster_table_cop_destination("cluster_slow_query"),
            ClusterTableCopDestination::AllTiDB
        );
        assert_eq!(
            get_cluster_table_cop_destination("CLUSTER_STATEMENTS_SUMMARY"),
            ClusterTableCopDestination::AllTiDB
        );
    }

    #[test]
    fn append_host_info_and_join_host_port() {
        assert_eq!(join_host_port("127.0.0.1", 10080), "127.0.0.1:10080");
        assert_eq!(join_host_port("::1", 10080), "[::1]:10080");
        let rows = vec![vec![tidb_types::datum::new_int_datum(42)]];
        let out = append_host_info_to_rows("127.0.0.1:10081", rows);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].len(), 2);
        assert_eq!(out[0][0].get_string(), b"127.0.0.1:10081");
        assert_eq!(out[0][1].get_int64(), 42);
    }
}
