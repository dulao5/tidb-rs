//! go-file: pkg/infoschema/cluster.go
//!
//! Cluster-table coprocessor routing classification (`AllTiDB` vs `DDLOwner`).

/// Table name of `information_schema.tiflash_replica` (routed to the DDL owner node).
pub const TABLE_TI_FLASH_REPLICA: &str = "TIFLASH_REPLICA";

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

#[cfg(test)]
mod tests {
    use super::*;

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
}
