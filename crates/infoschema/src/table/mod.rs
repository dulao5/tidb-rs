//! go-file: pkg/table/table.go
//!
//! Package `table` (block D06.4 part 1, specs/D06.4-table): the `Table` / `Index` interfaces,
//! the column metadata and default values ([`column`]), the index interface ([`index`]).
//! The implementation is [`crate::tables`] (`pkg/table/tables`).
//!
//! tidb-rs is read-only: the write half of the interfaces (`AddRecord`, `UpdateRecord`,
//! `RemoveRecord`, `Index.Create` / `Delete`, the mutate options, auto-ID allocation, check
//! constraints) is not ported (permanent exemption "write path", D06.4 spec §1.2).
//! Partitioned, cached and temporary tables are part 2: [`PartitionedTable`] and
//! [`CachedTable`] are markers until then, so that callers see the table kind and stop at a
//! boundary stub instead of reading such a table as a plain one.

// Error variables keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

pub mod column;
pub mod index;

use std::sync::{Arc, LazyLock};

use tidb_base::Error;
use tidb_base::dbterror::{ClassDDL, ClassExecutor, ClassTable};
use tidb_base::errno;
use tidb_kv::key::Key;
use tidb_model::TableInfo;

use crate::autoid::Allocators;
use crate::sieve::SieveSize;

pub use column::{Column, ColumnRef};
pub use index::{Index, IndexRef};

// go-exception: X commonMutateOpt.Ctx (write path only, D06.4 spec §1.2)
// go-exception: X commonMutateOpt.DupKeyCheck (write path only, D06.4 spec §1.2)
// go-exception: X commonMutateOpt.PessimisticLazyDupKeyCheck (write path only, D06.4 spec §1.2)
// go-exception: X NewAddRecordOpt (write path only, D06.4 spec §1.2)
// go-exception: X AddRecordOpt.IsUpdate (write path only, D06.4 spec §1.2)
// go-exception: X AddRecordOpt.GenerateRecordID (write path only, D06.4 spec §1.2)
// go-exception: X AddRecordOpt.ReserveAutoID (write path only, D06.4 spec §1.2)
// go-exception: X AddRecordOpt.GetCreateIdxOpt (write path only, D06.4 spec §1.2)
// go-exception: X NewUpdateRecordOpt (write path only, D06.4 spec §1.2)
// go-exception: X UpdateRecordOpt.SkipWriteUntouchedIndices (write path only, D06.4 spec §1.2)
// go-exception: X UpdateRecordOpt.GetAddRecordOpt (write path only, D06.4 spec §1.2)
// go-exception: X UpdateRecordOpt.GetAddRecordOptKeepRecordID (write path only, D06.4 spec §1.2)
// go-exception: X UpdateRecordOpt.GetCreateIdxOpt (write path only, D06.4 spec §1.2)
// go-exception: X RemoveRecordOpt.HasIndexesLayout (write path only, D06.4 spec §1.2)
// go-exception: X RemoveRecordOpt.GetIndexesLayout (write path only, D06.4 spec §1.2)
// go-exception: X RemoveRecordOpt.GetIndexLayout (write path only, D06.4 spec §1.2)
// go-exception: X NewRemoveRecordOpt (write path only, D06.4 spec §1.2)
// go-exception: X IndexesLayout.GetIndexLayout (write path only, D06.4 spec §1.2)
// go-exception: X IndexesLayout.applyRemoveRecordOpt (write path only, D06.4 spec §1.2)
// go-exception: X CommonMutateOptFunc.applyAddRecordOpt (write path only, D06.4 spec §1.2)
// go-exception: X CommonMutateOptFunc.applyUpdateRecordOpt (write path only, D06.4 spec §1.2)
// go-exception: X CommonMutateOptFunc.applyCreateIdxOpt (write path only, D06.4 spec §1.2)
// go-exception: X WithCtx (write path only, D06.4 spec §1.2)
// go-exception: X WithReserveAutoIDHint.applyAddRecordOpt (write path only, D06.4 spec §1.2)
// go-exception: X isUpdate.applyAddRecordOpt (write path only, D06.4 spec §1.2)
// go-exception: X skipWriteUntouchedIndices.applyUpdateRecordOpt (write path only, D06.4 spec §1.2)
// go-exception: X DupKeyCheckMode.applyAddRecordOpt (write path only, D06.4 spec §1.2)
// go-exception: X DupKeyCheckMode.applyUpdateRecordOpt (write path only, D06.4 spec §1.2)
// go-exception: X DupKeyCheckMode.applyCreateIdxOpt (write path only, D06.4 spec §1.2)
// go-exception: X PessimisticLazyDupKeyCheckMode.applyAddRecordOpt (write path only, D06.4 spec §1.2)
// go-exception: X PessimisticLazyDupKeyCheckMode.applyUpdateRecordOpt (write path only, D06.4 spec §1.2)
// go-exception: X PessimisticLazyDupKeyCheckMode.applyCreateIdxOpt (write path only, D06.4 spec §1.2)
// go-exception: X getIncrementAndOffset (write path only, D06.4 spec §1.2)
// go-exception: X AllocAutoIncrementValue (write path only, D06.4 spec §1.2)
// go-exception: X AllocBatchAutoIncrementValue (write path only, D06.4 spec §1.2)
// go-exception: X CheckRowConstraint (write path only, D06.4 spec §1.2)
// go-exception: X CheckRowConstraintWithDatum (write path only, D06.4 spec §1.2)

/// Type is used to distinguish between different tables that store data in different ways.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Type(pub i16);

/// NormalTable stores data in tikv, mocktikv and so on.
pub const NormalTable: Type = Type(0);
/// VirtualTable stores no data, just extract data from the memory struct.
pub const VirtualTable: Type = Type(1);
/// ClusterTable contains the `VirtualTable` in the all cluster tidb nodes.
pub const ClusterTable: Type = Type(2);

impl Type {
    /// IsNormalTable checks whether the table is a normal table type.
    // go: Type.IsNormalTable L1
    pub fn is_normal_table(self) -> bool {
        self == NormalTable
    }

    /// IsVirtualTable checks whether the table is a virtual table type.
    // go: Type.IsVirtualTable L1
    pub fn is_virtual_table(self) -> bool {
        self == VirtualTable
    }

    /// IsClusterTable checks whether the table is a cluster table type.
    // go: Type.IsClusterTable L1
    pub fn is_cluster_table(self) -> bool {
        self == ClusterTable
    }
}

macro_rules! table_err {
    ($(#[$m:meta])* $name:ident, $class:ident, $code:ident) => {
        $(#[$m])*
        pub static $name: LazyLock<Error> = LazyLock::new(|| $class.new_std(errno::$code));
    };
}

table_err!(
    /// ErrColumnCantNull is used for inserting null to a not null column.
    ErrColumnCantNull, ClassTable, ErrBadNull
);
table_err!(
    /// ErrUnknownColumn is returned when accessing an unknown column.
    ErrUnknownColumn, ClassTable, ErrBadField
);
table_err!(errDuplicateColumn, ClassTable, ErrFieldSpecifiedTwice);
table_err!(
    /// ErrWarnNullToNotnull is like ErrColumnCantNull but it's used in LOAD DATA
    ErrWarnNullToNotnull, ClassExecutor, ErrWarnNullToNotnull
);
table_err!(errGetDefaultFailed, ClassTable, ErrFieldGetDefaultFailed);
table_err!(
    /// ErrNoDefaultValue is used when insert a row, the column value is not given, and the
    /// column has not null flag and it doesn't have a default value.
    ErrNoDefaultValue, ClassTable, ErrNoDefaultForField
);
table_err!(
    /// ErrIndexOutBound returns for index column offset out of bound.
    ErrIndexOutBound, ClassTable, ErrIndexOutBound
);
table_err!(
    /// ErrUnsupportedOp returns for unsupported operation.
    ErrUnsupportedOp, ClassTable, ErrUnsupportedOp
);
table_err!(
    /// ErrRowNotFound returns for row not found.
    ErrRowNotFound, ClassTable, ErrRowNotFound
);
table_err!(
    /// ErrTableStateCantNone returns for table none state.
    ErrTableStateCantNone, ClassTable, ErrTableStateCantNone
);
table_err!(
    /// ErrColumnStateCantNone returns for column none state.
    ErrColumnStateCantNone, ClassTable, ErrColumnStateCantNone
);
table_err!(
    /// ErrColumnStateNonPublic returns for column non-public state.
    ErrColumnStateNonPublic, ClassTable, ErrColumnStateNonPublic
);
table_err!(
    /// ErrIndexStateCantNone returns for index none state.
    ErrIndexStateCantNone, ClassTable, ErrIndexStateCantNone
);
table_err!(
    /// ErrInvalidRecordKey returns for invalid record key.
    ErrInvalidRecordKey, ClassTable, ErrInvalidRecordKey
);
table_err!(
    /// ErrTruncatedWrongValueForField returns for truncate wrong value for field.
    ErrTruncatedWrongValueForField, ClassTable, ErrTruncatedWrongValueForField
);
table_err!(
    /// ErrUnknownPartition returns unknown partition error.
    ErrUnknownPartition, ClassTable, ErrUnknownPartition
);
table_err!(
    /// ErrNoPartitionForGivenValue returns table has no partition for value.
    ErrNoPartitionForGivenValue, ClassTable, ErrNoPartitionForGivenValue
);
table_err!(
    /// ErrLockOrActiveTransaction returns when execute unsupported statement in a lock session or an active transaction.
    ErrLockOrActiveTransaction, ClassTable, ErrLockOrActiveTransaction
);
table_err!(
    /// ErrSequenceHasRunOut returns when sequence has run out.
    ErrSequenceHasRunOut, ClassTable, ErrSequenceRunOut
);
table_err!(
    /// ErrRowDoesNotMatchGivenPartitionSet returns when the destination partition conflict with the partition selection.
    ErrRowDoesNotMatchGivenPartitionSet, ClassTable, ErrRowDoesNotMatchGivenPartitionSet
);
table_err!(
    /// ErrTempTableFull returns a table is full error, it's used by temporary table now.
    ErrTempTableFull, ClassTable, ErrRecordFileFull
);
table_err!(
    /// ErrOptOnCacheTable returns when exec unsupported opt at cache mode
    ErrOptOnCacheTable, ClassDDL, ErrOptOnCacheTable
);
table_err!(
    /// ErrCheckConstraintViolated return when check constraint is violated.
    ErrCheckConstraintViolated, ClassTable, ErrCheckConstraintViolated
);

/// Table is used to retrieve and modify rows in table.
///
/// The read half of Go's interface (`columnAPI`, `Indices`, `RecordPrefix`, `IndexPrefix`,
/// `Allocators`, `Meta`, `Type`, `GetPartitionedTable`). `WritableConstraint` and the
/// record mutations are the write path; `Allocators` takes no `AllocatorContext` (Go uses it
/// only for the alternative allocators of temporary tables, part 2).
pub trait Table: Send + Sync {
    /// Cols returns the columns of the table which is used in select, including hidden columns.
    // glue: interface method Table.Cols (columnAPI)
    fn cols(&self) -> &[ColumnRef];
    /// VisibleCols returns the columns of the table which is used in select, excluding hidden columns.
    // glue: interface method Table.VisibleCols (columnAPI)
    fn visible_cols(&self) -> &[ColumnRef];
    /// HiddenCols returns the hidden columns of the table.
    // glue: interface method Table.HiddenCols (columnAPI)
    fn hidden_cols(&self) -> &[ColumnRef];
    /// WritableCols returns columns of the table in writable states.
    // glue: interface method Table.WritableCols (columnAPI)
    fn writable_cols(&self) -> &[ColumnRef];
    /// DeletableCols returns columns of the table in deletable states.
    // glue: interface method Table.DeletableCols (columnAPI)
    fn deletable_cols(&self) -> &[ColumnRef];
    /// FullHiddenColsAndVisibleCols returns hidden columns in all states and unhidden
    /// columns in public states.
    // glue: interface method Table.FullHiddenColsAndVisibleCols (columnAPI)
    fn full_hidden_cols_and_visible_cols(&self) -> &[ColumnRef];
    /// Indices returns the indices of the table.
    // glue: interface method Table.Indices
    fn indices(&self) -> &[IndexRef];
    /// DeletableIndices returns delete-only indices of the table.
    // glue: interface method Table.DeletableIndices
    fn deletable_indices(&self) -> &[IndexRef];
    /// RecordPrefix returns the record key prefix.
    // glue: interface method Table.RecordPrefix
    fn record_prefix(&self) -> &Key;
    /// IndexPrefix returns the index key prefix.
    // glue: interface method Table.IndexPrefix
    fn index_prefix(&self) -> &Key;
    /// Allocators returns all allocators.
    // glue: interface method Table.Allocators
    fn allocators(&self) -> Allocators;
    /// Meta returns TableInfo.
    // glue: interface method Table.Meta
    fn meta(&self) -> &Arc<TableInfo>;
    /// Type returns the type of table
    // glue: interface method Table.Type
    fn type_(&self) -> Type;
    /// GetPartitionedTable returns nil if not partitioned
    // glue: interface method Table.GetPartitionedTable
    fn get_partitioned_table(&self) -> Option<&dyn PartitionedTable>;
    /// The table as a `PhysicalTable` (Go: the type assertion `t.(table.PhysicalTable)`).
    // glue: type assertion (mapping rule M-IFACE)
    fn as_physical_table(&self) -> Option<&dyn PhysicalTable>;
    /// The table as a `CachedTable` (Go: the type assertion `t.(table.CachedTable)`).
    // glue: type assertion (mapping rule M-IFACE)
    fn as_cached_table(&self) -> Option<&dyn CachedTable>;
    /// The table as a read-only `SequenceTable` (Go: the type assertion `t.(util.SequenceTable)`).
    // glue: type assertion (mapping rule M-IFACE)
    fn as_sequence_table(&self) -> Option<&dyn SequenceTable> {
        None
    }
    /// The heap size of the table (exception A3: the size the schema cache charges for it).
    // glue: A3 (Rust memory layout of the cached tables)
    fn mem_size(&self) -> u64;
    /// The concrete table (Go: a type assertion to the struct, e.g. `t.(*tables.TableCommon)`).
    // glue: type assertion (mapping rule M-IFACE)
    fn as_any(&self) -> &dyn std::any::Any;
}

/// A shared `table.Table` interface value.
pub type TableRef = Arc<dyn Table>;

impl SieveSize for TableRef {
    // glue: A3
    fn heap_size(&self) -> u64 {
        self.mem_size()
    }
}

/// PhysicalTable is an abstraction for two kinds of table representation: partition or
/// non-partitioned table. PhysicalID is a ID that can be used to construct a key ranges, all
/// the data in the key range belongs to the corresponding PhysicalTable. For a
/// non-partitioned table, its PhysicalID equals to its TableID; For a partition of a
/// partitioned table, its PhysicalID is the partition's ID.
pub trait PhysicalTable: Table {
    // glue: interface method PhysicalTable.GetPhysicalID
    fn get_physical_id(&self) -> i64;
}

/// Read-only projection of Go's `util.SequenceTable` (D06.3 Part 2 spec §2.2): exposes
/// `GetSequenceID` for `GetSequenceByName` / `LASTVAL`. Write-path sequence mutations
/// (`GetSequenceNextVal`, `SetSequenceVal`, `GetSequenceBaseEndRound`) remain `X` (D06.4 §1.2).
pub trait SequenceTable: Send + Sync {
    // glue: interface method util.SequenceTable.GetSequenceID
    fn get_sequence_id(&self) -> i64;
}

/// PartitionedTable is a Table, and it has a GetPartition() method. GetPartition() gets the
/// partition from a partition table by a physical table ID.
pub trait PartitionedTable: Table {
    // glue: interface method PartitionedTable.GetPartition
    fn get_partition(&self, pid: i64) -> Option<Arc<dyn PhysicalTable>>;

    // glue: interface method PartitionedTable.GetPartitionByRow
    fn get_partition_by_row(
        &self,
        ctx: &dyn tidb_sessionctx::exprctx::EvalContext,
        r: &[tidb_types::datum::Datum],
    ) -> Result<Arc<dyn PhysicalTable>, Error>;

    // glue: interface method PartitionedTable.GetPartitionIdxByRow
    fn get_partition_idx_by_row(
        &self,
        ctx: &dyn tidb_sessionctx::exprctx::EvalContext,
        r: &[tidb_types::datum::Datum],
    ) -> Result<isize, Error>;

    // glue: interface method PartitionedTable.GetAllPartitionIDs
    fn get_all_partition_ids(&self) -> Vec<i64>;

    // glue: interface method PartitionedTable.GetPartitionColumnIDs
    fn get_partition_column_ids(&self) -> Vec<i64>;

    // glue: interface method PartitionedTable.GetPartitionColumnNames
    fn get_partition_column_names(&self) -> Vec<tidb_parser::model::CIStr>;

    /// Returns the built [`crate::tables::partition::PartitionExpr`] (Go's
    /// `partitionedTable.PartitionExpr()`).
    // glue: interface method partitionedTable.PartitionExpr
    fn partition_expr(&self)
    -> Result<Option<Arc<crate::tables::partition::PartitionExpr>>, Error>;
}

pub use crate::tables::cache::{
    ImmutableKvCache, ImmutableKvCacheBuilder, ImmutableKvCacheIter, ImmutableKvCacheRevIter,
    MAX_CACHED_TABLE_LOAD_BYTES, TableCacheRuntime, TableSnapshotLoader,
};
pub use crate::tables::state_remote::{
    CachedTableLockType, TableCacheMetaRow, TableCacheMetaStore, TableCacheMetaTxn,
};
pub use tokio_util::sync::CancellationToken;

/// CachedTable is a Table, and it has a UpdateLockForRead() method. UpdateLockForRead()
/// according to the reasons for not meeting the read conditions, update the lock information,
/// And at the same time reload data from the original table.
///
/// Write-path `WriteLockAndKeepAlive` is not ported on read-only nodes (`X`, Rule 11).
pub trait CachedTable: Table {
    /// Initializes the cached table with control-plane runtime dependencies (Go `CachedTable.Init`).
    // glue: interface method CachedTable.Init
    fn init(&self, runtime: Arc<TableCacheRuntime>) -> Result<(), Error>;

    /// Lock-free read of the cached KV snapshot at `ts`. Returns `(Some(cache), false)` on a
    /// cache hit, `(None, true)` while an async load is in flight under a valid lease, or
    /// `(None, false)` on a miss/expired lease. Triggers background lease renewal when remaining
    /// lease `<= lease_duration / 2`.
    // glue: interface method CachedTable.TryReadFromCache
    fn try_read_from_cache(
        &self,
        ts: u64,
        lease_duration: std::time::Duration,
    ) -> (Option<Arc<ImmutableKvCache>>, bool);

    /// Asynchronously acquires/extends a `READ` lease on `mysql.table_cache_meta` and loads the
    /// table snapshot on `ControlRuntime`. Returns immediately without blocking `ExecPool`.
    // glue: interface method CachedTable.UpdateLockForRead
    fn update_lock_for_read(&self, ts: u64, lease_duration: std::time::Duration);

    /// Whether [`CachedTable::init`] has installed a [`TableCacheRuntime`].
    // glue: diagnostic state check
    fn is_initialized(&self) -> bool;
}

/// TableFromMeta builds a table.Table from *model.TableInfo. Currently, it is assigned to
/// tables.TableFromMeta in tidb package's init function.
// go-part: pkg/table/tables/tables.go init (the assignment `table.TableFromMeta = TableFromMeta`)
pub fn table_from_meta(allocs: Allocators, tbl_info: Arc<TableInfo>) -> Result<TableRef, Error> {
    crate::tables::table_from_meta(allocs, tbl_info)
}

/// MockTableFromMeta only serves for test.
// go-part: pkg/table/tables/tables.go init (the assignment `table.MockTableFromMeta = MockTableFromMeta`)
pub fn mock_table_from_meta(tbl_info: Arc<TableInfo>) -> Option<TableRef> {
    crate::tables::mock_table_from_meta(tbl_info)
}

/// Conservative heap estimate for a `std::collections::BTreeMap<K, V>`'s internal node
/// allocations (B=6: max 11 entries per leaf, min 5 after splits, 16-byte node header, and
/// 12 child pointers on internal nodes).
// glue: A3 (BTreeMap node heap upper-bound estimate)
#[inline]
pub(crate) fn btree_map_nodes_heap<K, V>(len: usize) -> usize {
    use std::mem::size_of;
    if len == 0 {
        return 0;
    }
    const MAX_KEYS: usize = 11;
    const MIN_KEYS: usize = 5;
    const MIN_CHILDREN: usize = 6;
    const MAX_CHILDREN: usize = 12;

    let leaf_size = 16 + MAX_KEYS * (size_of::<K>() + size_of::<V>());
    if len <= MAX_KEYS {
        return leaf_size;
    }
    let internal_size = leaf_size + MAX_CHILDREN * size_of::<usize>();
    let leaves = len.div_ceil(MIN_KEYS);
    let mut total = leaves * leaf_size;
    let mut level = leaves;
    while level > 1 {
        let parents = level.div_ceil(MIN_CHILDREN);
        total += parents * internal_size;
        level = parents;
    }
    total
}

/// The estimated heap size of a table info (exception A3, D06.3 spec §5.3 & part2-560-spec.md
/// §5.1): the struct, `Arc` control blocks, column/index/partition/FK/constraint/view/sequence
/// metadata, `FieldType` strings/enums, and backing `Vec`/`String` capacities charged against
/// `tidb_schema_cache_size`.
// glue: A3 (Rust size estimate of model.TableInfo)
pub fn table_info_mem_size(t: &TableInfo) -> u64 {
    use std::mem::size_of;
    use tidb_parser::model::CIStr;
    const ARC_OVERHEAD: usize = 16;

    #[inline]
    fn str_heap(s: &str, cap: usize) -> usize {
        if cap > 0 { cap } else { s.len() }
    }
    #[inline]
    fn cistr_heap(c: &CIStr) -> usize {
        str_heap(&c.o, c.o.capacity()) + str_heap(&c.l, c.l.capacity())
    }
    #[inline]
    fn json_val_heap(v: &tidb_base::gostd::json::Value) -> usize {
        use tidb_base::gostd::json::Value;
        match v {
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::Int(_) => 0,
            Value::String(s) => str_heap(s, s.capacity()),
            Value::Array(a) => {
                a.capacity() * size_of::<Value>() + a.iter().map(json_val_heap).sum::<usize>()
            }
            Value::Object(m) => {
                btree_map_nodes_heap::<String, Value>(m.len())
                    + m.iter()
                        .map(|(k, v)| str_heap(k, k.capacity()) + json_val_heap(v))
                        .sum::<usize>()
            }
        }
    }
    #[inline]
    fn any_val_heap(v: &tidb_model::AnyValue) -> usize {
        match v {
            tidb_model::AnyValue::Value(val) => json_val_heap(val),
            tidb_model::AnyValue::GoString(b) => b.capacity(),
        }
    }

    let mut n = size_of::<TableInfo>()
        + ARC_OVERHEAD
        + cistr_heap(&t.name)
        + str_heap(&t.comment, t.comment.capacity())
        + str_heap(&t.charset, t.charset.capacity())
        + str_heap(&t.collate, t.collate.capacity())
        + str_heap(&t.compression, t.compression.capacity());

    if let Some(cols) = &t.columns {
        n += cols.capacity() * size_of::<Arc<tidb_model::ColumnInfo>>();
        for c in cols {
            // `FieldType.charset` and `FieldType.collate` are globally interned `&'static str`
            // (zero per-table heap allocation; `crates/parser/src/types/field_type.rs`).
            n += size_of::<tidb_model::ColumnInfo>()
                + ARC_OVERHEAD
                + cistr_heap(&c.name)
                + str_heap(&c.comment, c.comment.capacity())
                + str_heap(&c.generated_expr_string, c.generated_expr_string.capacity())
                + any_val_heap(&c.origin_default_value)
                + any_val_heap(&c.default_value);
            if let Some(elems) = c.field_type.get_elems() {
                n += elems.len() * (size_of::<Vec<u8>>() + size_of::<bool>());
                for e in elems {
                    n += e.capacity();
                }
            }
            if let Some(b) = &c.origin_default_value_bit {
                n += b.len();
            }
            if let Some(b) = &c.default_value_bit {
                n += b.len();
            }
        }
    }
    if let Some(indices) = &t.indices {
        n += indices.capacity() * size_of::<Arc<tidb_model::IndexInfo>>();
        for i in indices {
            n += size_of::<tidb_model::IndexInfo>()
                + ARC_OVERHEAD
                + cistr_heap(&i.name)
                + cistr_heap(&i.table)
                + str_heap(&i.comment, i.comment.capacity())
                + str_heap(&i.condition_expr_string, i.condition_expr_string.capacity());
            if let Some(icols) = &i.columns {
                n += icols.capacity() * size_of::<tidb_model::IndexColumn>();
                for ic in icols {
                    n += cistr_heap(&ic.name);
                }
            }
        }
    }
    #[inline]
    fn policy_ref_heap(p: &Option<Box<tidb_model::PolicyRefInfo>>) -> usize {
        if let Some(pr) = p {
            size_of::<tidb_model::PolicyRefInfo>() + cistr_heap(&pr.name)
        } else {
            0
        }
    }
    #[inline]
    fn partition_defs_heap(defs: &Option<Vec<tidb_model::PartitionDefinition>>) -> usize {
        let Some(defs) = defs else {
            return 0;
        };
        let mut bytes = defs.capacity() * size_of::<tidb_model::PartitionDefinition>();
        for d in defs {
            bytes += cistr_heap(&d.name)
                + str_heap(&d.comment, d.comment.capacity())
                + policy_ref_heap(&d.placement_policy_ref);
            if let Some(lt) = &d.less_than {
                bytes += lt.capacity() * size_of::<String>();
                for s in lt {
                    bytes += str_heap(s, s.capacity());
                }
            }
            if let Some(in_vals) = &d.in_values {
                bytes += in_vals.capacity() * size_of::<Option<Vec<String>>>();
                for group in in_vals.iter().flatten() {
                    bytes += group.capacity() * size_of::<String>();
                    for s in group {
                        bytes += str_heap(s, s.capacity());
                    }
                }
            }
        }
        bytes
    }

    if let Some(fks) = &t.foreign_keys {
        n += fks.capacity() * size_of::<tidb_model::FKInfo>();
        for f in fks {
            n += cistr_heap(&f.name) + cistr_heap(&f.ref_schema) + cistr_heap(&f.ref_table);
            if let Some(cols) = &f.cols {
                n += cols.capacity() * size_of::<CIStr>();
                for c in cols {
                    n += cistr_heap(c);
                }
            }
            if let Some(rcols) = &f.ref_cols {
                n += rcols.capacity() * size_of::<CIStr>();
                for c in rcols {
                    n += cistr_heap(c);
                }
            }
        }
    }
    if let Some(constraints) = &t.constraints {
        n += constraints.capacity() * size_of::<tidb_model::ConstraintInfo>();
        for c in constraints {
            n += cistr_heap(&c.name) + str_heap(&c.expr_string, c.expr_string.capacity());
        }
    }
    if let Some(p) = &t.partition {
        n += size_of::<tidb_model::PartitionInfo>()
            + str_heap(&p.expr, p.expr.capacity())
            + str_heap(&p.ddl_expr, p.ddl_expr.capacity())
            + partition_defs_heap(&p.definitions)
            + partition_defs_heap(&p.adding_definitions)
            + partition_defs_heap(&p.dropping_definitions);
        if let Some(cols) = &p.columns {
            n += cols.capacity() * size_of::<CIStr>();
            for c in cols {
                n += cistr_heap(c);
            }
        }
        if let Some(cols) = &p.ddl_columns {
            n += cols.capacity() * size_of::<CIStr>();
            for c in cols {
                n += cistr_heap(c);
            }
        }
        if let Some(ids) = &p.new_partition_ids {
            n += ids.capacity() * size_of::<i64>();
        }
        if let Some(ids) = &p.original_partition_ids_order {
            n += ids.capacity() * size_of::<i64>();
        }
        if let Some(states) = &p.states {
            n += states.capacity() * size_of::<tidb_model::PartitionState>();
        }
    }
    n += policy_ref_heap(&t.placement_policy_ref);
    if let Some(v) = &t.view {
        n += size_of::<tidb_model::ViewInfo>() + str_heap(&v.select_stmt, v.select_stmt.capacity());
    }
    if t.sequence.is_some() {
        n += size_of::<tidb_model::SequenceInfo>();
    }
    if t.lock.is_some() {
        n += size_of::<tidb_model::TableLockInfo>();
    }
    if t.tiflash_replica.is_some() {
        n += size_of::<tidb_model::TiFlashReplicaInfo>();
    }
    if t.stats_options.is_some() {
        n += size_of::<tidb_model::StatsOptions>();
    }
    if t.exchange_partition_info.is_some() {
        n += size_of::<tidb_model::ExchangePartitionInfo>();
    }
    if t.ttl_info.is_some() {
        n += size_of::<tidb_model::TTLInfo>();
    }
    if t.affinity.is_some() {
        n += size_of::<tidb_model::TableAffinityInfo>();
    }
    if t.softdelete_info.is_some() {
        n += size_of::<tidb_model::SoftdeleteInfo>();
    }
    n as u64
}
