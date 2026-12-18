//! go-file: pkg/planner/util/tablesampler/sample.go
//!
//! `TableSampleInfo`, the TABLESAMPLE clause a `DataSource` and its `PhysicalTableSample`
//! carry to the executor.

use std::sync::Arc;

use tidb_expression::Schema;
use tidb_infoschema::table::TableRef;
use tidb_parser::ast::{SampleClauseUnitType, SampleMethodType};

/// `ast.TableSample` as the plan reads it: Go keeps the AST node; the executor reads only
/// `SampleMethod`, so the clause's method and unit are copied (the Rust AST is not shared
/// with the plan).
#[derive(Clone, Copy, Debug)]
pub struct TableSampleAst {
    pub sample_method: SampleMethodType,
    pub sample_clause_unit: SampleClauseUnitType,
}

/// The plan builder's `partitionedTable` (`[]table.PartitionedTable`): the partitioned tables
/// built so far in the statement.
// glue: Debug for a list of table handles (Go's slice of interfaces)
#[derive(Clone, Default)]
pub struct PartitionedTables(pub Vec<TableRef>);

impl std::fmt::Debug for PartitionedTables {
    // glue: Debug (table handles print their IDs)
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.0.iter().map(|t| t.meta().id))
            .finish()
    }
}

/// TableSampleInfo contains the information for PhysicalTableSample.
#[derive(Clone, Debug)]
pub struct TableSampleInfo {
    pub ast_node: TableSampleAst,
    pub full_schema: Schema,
    pub partitions: PartitionedTables,
}

impl TableSampleInfo {
    /// MemoryUsage return the memory usage of TableSampleInfo
    // go: TableSampleInfo.MemoryUsage L1
    pub fn memory_usage(&self) -> i64 {
        const SIZE_OF_POINTER: i64 = 8;
        const SIZE_OF_SLICE: i64 = 24;
        const SIZE_OF_INTERFACE: i64 = 16;
        // unsafe.Sizeof(ast.TableSample{}): node (text + offset: 24 + 8), SampleMethod int8,
        // Expr interface, SampleClauseUnit int8, RepeatableSeed interface.
        const SIZE_OF_TABLE_SAMPLE: i64 = 80;
        SIZE_OF_POINTER * 2
            + SIZE_OF_SLICE
            + self.partitions.0.capacity() as i64 * SIZE_OF_INTERFACE
            + SIZE_OF_TABLE_SAMPLE
            + self.full_schema.memory_usage()
    }
}

/// NewTableSampleInfo creates a new TableSampleInfo.
// go: NewTableSampleInfo L1
pub fn new_table_sample_info(
    node: Option<&tidb_parser::ast::TableSample>,
    full_schema: &Schema,
    pt: &PartitionedTables,
) -> Option<Arc<TableSampleInfo>> {
    let node = node?;
    Some(Arc::new(TableSampleInfo {
        ast_node: TableSampleAst {
            sample_method: node.sample_method,
            sample_clause_unit: node.sample_clause_unit,
        },
        full_schema: full_schema.clone(),
        partitions: pt.clone(),
    }))
}
