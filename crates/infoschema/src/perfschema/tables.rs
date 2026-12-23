//! go-file: pkg/infoschema/perfschema/tables.go
//!
//! Predefined `PERFORMANCE_SCHEMA` virtual table implementation (`perfSchemaTable`, block D06.6).
//! Row retrieval (`getRows`, `IterRecords`, `dataForRemoteProfile`) belongs to memory-table
//! execution (blocked-by:D10.11).

#![allow(non_upper_case_globals)]

use std::sync::Arc;

use tidb_base::{Error, go_args};
use tidb_kv::key::Key;
use tidb_model::{StateNone, TableInfo};

use crate::autoid::{Allocators, PerformanceSchemaDBID};
use crate::builder::Factory;
use crate::table::{
    CachedTable, ColumnRef, ErrIndexStateCantNone, IndexRef, PartitionedTable, PhysicalTable,
    Table, TableRef, Type, VirtualTable, column,
};
use crate::tables::index::new_index;

pub const tableNameGlobalStatus: &str = "global_status";
pub const tableNameSessionStatus: &str = "session_status";
pub const tableNameSetupActors: &str = "setup_actors";
pub const tableNameSetupObjects: &str = "setup_objects";
pub const tableNameSetupInstruments: &str = "setup_instruments";
pub const tableNameSetupConsumers: &str = "setup_consumers";
pub const tableNameEventsStatementsCurrent: &str = "events_statements_current";
pub const tableNameEventsStatementsHistory: &str = "events_statements_history";
pub const tableNameEventsStatementsHistoryLong: &str = "events_statements_history_long";
pub const tableNamePreparedStatementsInstances: &str = "prepared_statements_instances";
pub const tableNameEventsTransactionsCurrent: &str = "events_transactions_current";
pub const tableNameEventsTransactionsHistory: &str = "events_transactions_history";
pub const tableNameEventsTransactionsHistoryLong: &str = "events_transactions_history_long";
pub const tableNameEventsStagesCurrent: &str = "events_stages_current";
pub const tableNameEventsStagesHistory: &str = "events_stages_history";
pub const tableNameEventsStagesHistoryLong: &str = "events_stages_history_long";
pub const tableNameEventsStatementsSummaryByDigest: &str = "events_statements_summary_by_digest";
pub const tableNameTiDBProfileCPU: &str = "tidb_profile_cpu";
pub const tableNameTiDBProfileMemory: &str = "tidb_profile_memory";
pub const tableNameTiDBProfileMutex: &str = "tidb_profile_mutex";
pub const tableNameTiDBProfileAllocs: &str = "tidb_profile_allocs";
pub const tableNameTiDBProfileBlock: &str = "tidb_profile_block";
pub const tableNameTiDBProfileGoroutines: &str = "tidb_profile_goroutines";
pub const tableNameTiKVProfileCPU: &str = "tikv_profile_cpu";
pub const tableNamePDProfileCPU: &str = "pd_profile_cpu";
pub const tableNamePDProfileMemory: &str = "pd_profile_memory";
pub const tableNamePDProfileMutex: &str = "pd_profile_mutex";
pub const tableNamePDProfileAllocs: &str = "pd_profile_allocs";
pub const tableNamePDProfileBlock: &str = "pd_profile_block";
pub const tableNamePDProfileGoroutines: &str = "pd_profile_goroutines";
pub const tableNameSessionAccountConnectAttrs: &str = "session_account_connect_attrs";
pub const tableNameSessionConnectAttrs: &str = "session_connect_attrs";
pub const tableNameSessionVariables: &str = "session_variables";

const TABLE_ID_MAP: &[(&str, i64)] = &[
    (tableNameGlobalStatus, PerformanceSchemaDBID + 1),
    (tableNameSessionStatus, PerformanceSchemaDBID + 2),
    (tableNameSetupActors, PerformanceSchemaDBID + 3),
    (tableNameSetupObjects, PerformanceSchemaDBID + 4),
    (tableNameSetupInstruments, PerformanceSchemaDBID + 5),
    (tableNameSetupConsumers, PerformanceSchemaDBID + 6),
    (tableNameEventsStatementsCurrent, PerformanceSchemaDBID + 7),
    (tableNameEventsStatementsHistory, PerformanceSchemaDBID + 8),
    (
        tableNameEventsStatementsHistoryLong,
        PerformanceSchemaDBID + 9,
    ),
    (
        tableNamePreparedStatementsInstances,
        PerformanceSchemaDBID + 10,
    ),
    (
        tableNameEventsTransactionsCurrent,
        PerformanceSchemaDBID + 11,
    ),
    (
        tableNameEventsTransactionsHistory,
        PerformanceSchemaDBID + 12,
    ),
    (
        tableNameEventsTransactionsHistoryLong,
        PerformanceSchemaDBID + 13,
    ),
    (tableNameEventsStagesCurrent, PerformanceSchemaDBID + 14),
    (tableNameEventsStagesHistory, PerformanceSchemaDBID + 15),
    (tableNameEventsStagesHistoryLong, PerformanceSchemaDBID + 16),
    (
        tableNameEventsStatementsSummaryByDigest,
        PerformanceSchemaDBID + 17,
    ),
    (tableNameTiDBProfileCPU, PerformanceSchemaDBID + 18),
    (tableNameTiDBProfileMemory, PerformanceSchemaDBID + 19),
    (tableNameTiDBProfileMutex, PerformanceSchemaDBID + 20),
    (tableNameTiDBProfileAllocs, PerformanceSchemaDBID + 21),
    (tableNameTiDBProfileBlock, PerformanceSchemaDBID + 22),
    (tableNameTiDBProfileGoroutines, PerformanceSchemaDBID + 23),
    (tableNameTiKVProfileCPU, PerformanceSchemaDBID + 24),
    (tableNamePDProfileCPU, PerformanceSchemaDBID + 25),
    (tableNamePDProfileMemory, PerformanceSchemaDBID + 26),
    (tableNamePDProfileMutex, PerformanceSchemaDBID + 27),
    (tableNamePDProfileAllocs, PerformanceSchemaDBID + 28),
    (tableNamePDProfileBlock, PerformanceSchemaDBID + 29),
    (tableNamePDProfileGoroutines, PerformanceSchemaDBID + 30),
    (tableNameSessionVariables, PerformanceSchemaDBID + 31),
    (tableNameSessionConnectAttrs, PerformanceSchemaDBID + 32),
    (
        tableNameSessionAccountConnectAttrs,
        PerformanceSchemaDBID + 33,
    ),
];

// glue: Go map lookup tableIDMap[name]
pub(crate) fn table_id(name: &str) -> Option<i64> {
    TABLE_ID_MAP
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, id)| *id)
}

/// `perfSchemaTable` stands for the fake table all its data is in the memory.
#[allow(non_camel_case_types)]
pub struct perfSchemaTable {
    virtual_table: crate::memtables::DummyVirtualTable,
    meta: Arc<TableInfo>,
    cols: Vec<ColumnRef>,
    tp: Type,
    indices: Vec<IndexRef>,
    mem_size: u64,
}

/// IsPredefinedTable judges whether this table is predefined.
// go: IsPredefinedTable L1
pub fn is_predefined_table(table_name: &str) -> bool {
    let lower = tidb_base::gostd::to_lower(table_name);
    table_id(&lower).is_some()
}

// go: tableFromMeta L2 (plugin tables are not supported)
pub(crate) fn table_from_meta(
    _allocs: Allocators,
    _factory: Option<&Factory>,
    meta: Arc<TableInfo>,
) -> Result<TableRef, Error> {
    Ok(Arc::new(create_perf_schema_table(meta)?))
}

// go: createPerfSchemaTable L1
pub(crate) fn create_perf_schema_table(meta: Arc<TableInfo>) -> Result<perfSchemaTable, Error> {
    let columns: Vec<ColumnRef> = meta
        .columns
        .iter()
        .flatten()
        .map(|col_info| Arc::new(column::to_column(Arc::clone(col_info))))
        .collect();
    let mem_size = crate::table::table_info_mem_size(&meta);
    let mut t = perfSchemaTable {
        virtual_table: crate::memtables::DummyVirtualTable::default(),
        meta,
        cols: columns,
        tp: VirtualTable,
        indices: Vec::new(),
        mem_size,
    };
    init_table_indices(&mut t)?;
    Ok(t)
}

// go: initTableIndices L1
fn init_table_indices(t: &mut perfSchemaTable) -> Result<(), Error> {
    for idx_info in t.meta.indices.iter().flatten() {
        if idx_info.state == StateNone {
            return Err(
                ErrIndexStateCantNone.gen_with_stack_by_args(go_args![idx_info.name.o.clone()])
            );
        }
        let idx = new_index(t.meta.id, &t.meta, Arc::clone(idx_info))?;
        t.indices.push(idx);
    }
    Ok(())
}

impl Table for perfSchemaTable {
    // go: perfSchemaTable.Cols L1
    fn cols(&self) -> &[ColumnRef] {
        &self.cols
    }

    // go: perfSchemaTable.VisibleCols L1
    fn visible_cols(&self) -> &[ColumnRef] {
        &self.cols
    }

    // go: perfSchemaTable.HiddenCols L1
    fn hidden_cols(&self) -> &[ColumnRef] {
        &[]
    }

    // go: perfSchemaTable.WritableCols L1
    fn writable_cols(&self) -> &[ColumnRef] {
        &self.cols
    }

    // go: perfSchemaTable.DeletableCols L1
    fn deletable_cols(&self) -> &[ColumnRef] {
        &self.cols
    }

    // go: perfSchemaTable.FullHiddenColsAndVisibleCols L1
    fn full_hidden_cols_and_visible_cols(&self) -> &[ColumnRef] {
        &self.cols
    }

    // go: perfSchemaTable.Indices L1
    fn indices(&self) -> &[IndexRef] {
        &self.indices
    }

    // go: perfSchemaTable.DeletableIndices L1
    fn deletable_indices(&self) -> &[IndexRef] {
        &[]
    }

    // glue: delegates to embedded DummyVirtualTable (Go VirtualTable.RecordPrefix)
    fn record_prefix(&self) -> &Key {
        self.virtual_table.record_prefix()
    }

    // glue: delegates to embedded DummyVirtualTable (Go VirtualTable.IndexPrefix)
    fn index_prefix(&self) -> &Key {
        self.virtual_table.index_prefix()
    }

    // glue: delegates to embedded DummyVirtualTable (Go VirtualTable.Allocators)
    fn allocators(&self) -> Allocators {
        self.virtual_table.allocators()
    }

    // go: perfSchemaTable.Meta L1
    fn meta(&self) -> &Arc<TableInfo> {
        &self.meta
    }

    // go: perfSchemaTable.Type L1
    fn type_(&self) -> Type {
        self.tp
    }

    // go: perfSchemaTable.GetPartitionedTable L1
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

impl PhysicalTable for perfSchemaTable {
    // go: perfSchemaTable.GetPhysicalID L1
    fn get_physical_id(&self) -> i64 {
        self.meta.id
    }
}
