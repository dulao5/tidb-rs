//! go-file: pkg/table/tables/partition.go
//!
//! Partitioned table abstraction and partition expression builders (block D06.4 part 2,
//! Deep Line A3 `PART1`, `specs/D09.12-partition-pruning/spec.md` §1.1).
//!
//! Covers all 77 read-path and dynamic-pruning functions of `pkg/table/tables/partition.go`:
//! - `Partition` (`PhysicalTable`), `PartitionedTableImpl` (`partitionedTable`), and
//!   `PartitionTableWithGivenSets` (`partitionTableWithGivenSets`), sharing column `Arc`s
//!   with the parent without mutating `TableInfo` (N13 `M-SHARE`).
//! - `PartitionExpr` builders and row/range locators for all 6 TiDB partition types:
//!   `RANGE`, `RANGE COLUMNS`, `HASH`, `KEY`, `LIST`, and `LIST COLUMNS`.
//!
//! Permanent exemptions ("write path" / test-only, D06.4 spec §1.2):
//! `partitionedTable.{AddRecord, UpdateRecord, RemoveRecord, CheckForExchangePartition,
//! locateReorgPartition}`, `partitionedTableAddRecord`, `partitionedTableUpdateRecord`,
//! `partitionTableWithGivenSets.{AddRecord, UpdateRecord}`, `dataEqRec`,
//! `checkConstraintForExchangePartition`, `GetReorganizedPartitionedTable`, and
//! `PartitionRecordKey`.

#![allow(non_upper_case_globals)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, OnceLock};

use tidb_base::dbterror::ErrPartitionConstDomain;
use tidb_base::errors::errorf;
use tidb_base::gostd::crc32;
use tidb_base::mysql::{
    ModeAllowInvalidDates, SQLMode, TypeDate, TypeDatetime, TypeLong, TypeLonglong,
    has_unsigned_flag,
};
use tidb_base::{Error, errno, go_args, log_error, terror::ClassParser};
use tidb_chunk::Row;
use tidb_chunk::mutrow::{MutRow, mut_row_from_datums, mut_row_from_types};
use tidb_codec::codec as key_codec;
use tidb_codec::number::encode_int_to_cmp_uint;
use tidb_expression::builtin_cast::build_cast_function;
use tidb_expression::column::Column;
use tidb_expression::expression::{EvalState, ExprRef, column_infos_to_columns_and_names};
use tidb_expression::schema::{Schema, new_schema};
use tidb_expression::simple_rewriter::{
    BuildOptions, build_simple_expr, find_field_name_idx_by_col_name,
    is_simple_expr_builder_registered, parse_simple_expr,
};
use tidb_expression::util::extract_columns;
use tidb_kv::key::Key;
use tidb_model::{
    ActionAlterTablePartitioning, ActionRemovePartitioning, ActionReorganizePartition,
    ActionTruncateTablePartition, IndexInfo, PartitionDefinition, StateDeleteReorganization,
    StatePublic, StateWriteOnly, TableInfo,
};
use tidb_parser::ast;
use tidb_parser::model::{
    CIStr, PartitionType, PartitionTypeHash, PartitionTypeKey, PartitionTypeList,
    PartitionTypeNone, PartitionTypeRange,
};
use tidb_parser::types::{ETString, FieldType};
use tidb_parser::{ParseOptions, parse};
use tidb_sessionctx::errctx::{self, ErrGroupTruncate, LevelIgnore, LevelMap};
use tidb_sessionctx::exprctx::{BuildContextRef, EvalContext};
use tidb_sessionctx::exprstatic::{
    new_eval_context, new_expr_context, with_err_level_map, with_eval_ctx, with_sql_mode,
    with_type_flags,
};
use tidb_sessionctx::ranger::Range;
use tidb_types::context::{Context as TypeContext, StrictFlags};
use tidb_types::datum::{
    Datum, KindMaxValue, KindMinNotNull, KindNull, get_max_value, get_min_value,
};
use tidb_types::field_name::FieldName;
use tidb_types::field_type::new_field_type;
use tidb_types::stringutil;

use crate::autoid::Allocators;
use crate::table::column::{ColumnRef, find_col_lower_case};
use crate::table::{
    CachedTable, ErrNoPartitionForGivenValue, ErrRowDoesNotMatchGivenPartitionSet,
    ErrUnknownColumn, ErrUnknownPartition, IndexRef, PartitionedTable, PhysicalTable, Table,
    TableRef, Type,
};
use crate::tables::{TableCommon, init_table_common_with_indices_slice, init_table_indices};

// go-exception: X partitionedTable.AddRecord (write path, D06.4 spec §1.2)
// go-exception: X partitionedTableAddRecord (write path, D06.4 spec §1.2)
// go-exception: X partitionTableWithGivenSets.AddRecord (write path, D06.4 spec §1.2)
// go-exception: X partitionedTable.UpdateRecord (write path, D06.4 spec §1.2)
// go-exception: X partitionTableWithGivenSets.UpdateRecord (write path, D06.4 spec §1.2)
// go-exception: X partitionedTableUpdateRecord (write path, D06.4 spec §1.2)
// go-exception: X partitionedTable.RemoveRecord (write path, D06.4 spec §1.2)
// go-exception: X dataEqRec (write path, D06.4 spec §1.2)
// go-exception: X partitionedTable.CheckForExchangePartition (write path, D06.4 spec §1.2)
// go-exception: X checkConstraintForExchangePartition (write path, D06.4 spec §1.2)
// go-exception: X GetReorganizedPartitionedTable (DDL reorganize write path, D06.4 spec §1.2)
// go-exception: X partitionedTable.locateReorgPartition (DDL reorganize write path, D06.4 spec §1.2)
// go-exception: X PartitionRecordKey (test-only helper, D06.4 spec §1.2)

/// Go `partition`: a single physical partition of a [`PartitionedTableImpl`].
///
/// Per `N13` §3 Rule 4 (`specs/exceptions/N13-shared-metadata/spec.md`), child `Partition`
/// stores no parent `Arc` or `Weak` pointer (zero read-path callers in Go v8.5.8 call
/// `GetPartitionedTable()` on a child partition).
pub struct Partition {
    pub common: TableCommon,
}

impl Table for Partition {
    // glue: embedded TableCommon.Cols
    fn cols(&self) -> &[ColumnRef] {
        self.common.cols()
    }
    // glue: embedded TableCommon.VisibleCols
    fn visible_cols(&self) -> &[ColumnRef] {
        self.common.visible_cols()
    }
    // glue: embedded TableCommon.HiddenCols
    fn hidden_cols(&self) -> &[ColumnRef] {
        self.common.hidden_cols()
    }
    // glue: embedded TableCommon.WritableCols
    fn writable_cols(&self) -> &[ColumnRef] {
        self.common.writable_cols()
    }
    // glue: embedded TableCommon.DeletableCols
    fn deletable_cols(&self) -> &[ColumnRef] {
        self.common.deletable_cols()
    }
    // glue: embedded TableCommon.FullHiddenColsAndVisibleCols
    fn full_hidden_cols_and_visible_cols(&self) -> &[ColumnRef] {
        self.common.full_hidden_cols_and_visible_cols()
    }
    // glue: embedded TableCommon.Indices
    fn indices(&self) -> &[IndexRef] {
        self.common.indices()
    }
    // glue: embedded TableCommon.DeletableIndices
    fn deletable_indices(&self) -> &[IndexRef] {
        self.common.deletable_indices()
    }
    // glue: embedded TableCommon.RecordPrefix
    fn record_prefix(&self) -> &Key {
        self.common.record_prefix()
    }
    // glue: embedded TableCommon.IndexPrefix
    fn index_prefix(&self) -> &Key {
        self.common.index_prefix()
    }
    // glue: embedded TableCommon.Allocators
    fn allocators(&self) -> Allocators {
        self.common.allocators()
    }
    // glue: embedded TableCommon.Meta
    fn meta(&self) -> &Arc<TableInfo> {
        self.common.meta()
    }
    // glue: embedded TableCommon.Type
    fn type_(&self) -> Type {
        self.common.type_()
    }
    // go: partition.GetPartitionedTable L2 (M-SHARE: N13 §3 Rule 4 child holds no parent pointer; 0 read-path callers in Go v8.5.8)
    fn get_partitioned_table(&self) -> Option<&dyn PartitionedTable> {
        None
    }
    // glue: type assertion p.(table.PhysicalTable) (M-IFACE)
    fn as_physical_table(&self) -> Option<&dyn PhysicalTable> {
        Some(self)
    }
    // glue: a partition is not a CachedTable
    fn as_cached_table(&self) -> Option<&dyn CachedTable> {
        None
    }
    // glue: A3
    fn mem_size(&self) -> u64 {
        self.common.mem_size()
    }
    // glue: type assertion (M-IFACE)
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl PhysicalTable for Partition {
    // go: partition.GetPhysicalID L1
    fn get_physical_id(&self) -> i64 {
        self.common.get_physical_id()
    }
}

/// Go `partitionedTable`: a partitioned table containing its physical [`Partition`]s and
/// compiled [`PartitionExpr`].
pub struct PartitionedTableImpl {
    pub common: TableCommon,
    /// Built eagerly in [`new_partitioned_table`] whenever `expression.BuildSimpleExpr` is
    /// registered; lazily built on first [`PartitionedTable::partition_expr`] call if loaded
    /// in a lower-rank `tidb-infoschema` unit test before planner registration.
    partition_expr: OnceLock<Result<Option<Arc<PartitionExpr>>, Error>>,
    partitions: HashMap<i64, Arc<Partition>>,
    eval_buffer_types: Vec<FieldType>,
    /// Double-write partitions during DDL reorganize (excluded by `GetAllPartitionIDs`).
    double_write_partitions: HashSet<i64>,
    /// Cached heap size charged against `tidb_schema_cache_size` (exception A3).
    /// Computed once at construction so SIEVE insert/evict accounting stays immutable.
    mem_size: u64,
}

/// Go `partitionTableWithGivenSets`: wraps a [`PartitionedTableImpl`] restricted to an
/// explicit `PARTITION (p0, ...)` set.
pub struct PartitionTableWithGivenSets {
    inner: TableRef,
    given_set_partitions: HashSet<i64>,
}

/// `newPartitionedTable` (`pkg/table/tables/partition.go:112`).
// go: newPartitionedTable L2 (N13 passes index slices without mutating TableInfo; no sync.Pool evalBufferPool per M-POOL; lazy OnceLock fallback only when BuildSimpleExpr is unregistered in rank-9 tests)
pub fn new_partitioned_table(
    tbl: TableCommon,
    tbl_info: &Arc<TableInfo>,
) -> Result<TableRef, Error> {
    let pi = match tbl_info.get_partition_info() {
        Some(pi) if !pi.definitions.as_deref().unwrap_or(&[]).is_empty() => pi,
        _ => return Err(ErrUnknownPartition.clone()),
    };

    let mut common = tbl.copy();
    init_table_indices(&mut common)?;

    let partition_expr_cell = OnceLock::new();
    if is_simple_expr_builder_registered() {
        match new_partition_expr(
            tbl_info,
            pi.type_,
            &pi.expr,
            pi.columns.as_deref().unwrap_or(&[]),
            pi.definitions.as_deref().unwrap_or(&[]),
        ) {
            Ok(pe) => {
                let _ = partition_expr_cell.set(Ok(pe.map(Arc::new)));
            }
            Err(err) if tidb_base::blocked::blocked_by(&err).is_some() => {
                // Defer unported-builtin (`blocked-by:*`) errors until `partition_expr()` /
                // row-locator calls so `InfoSchema` reload and MDL schema-version sync never
                // stall on partitioned tables whose `PARTITION BY` or virtual columns use an
                // unported builtin. Real Go errors still propagate eagerly.
                let _ = partition_expr_cell.set(Err(err));
            }
            Err(err) => return Err(err),
        }
    }

    let eval_buffer_types = init_eval_buffer_type(&common);

    let orig_indices: &[Arc<IndexInfo>] = tbl_info.indices.as_deref().unwrap_or(&[]);
    let mut dropping_definition_indices: Vec<Arc<IndexInfo>> =
        Vec::with_capacity(orig_indices.len());
    let mut adding_definition_indices: Vec<Arc<IndexInfo>> = Vec::with_capacity(orig_indices.len());
    let changes_are_public =
        pi.ddl_state == StateDeleteReorganization || pi.ddl_state == StatePublic;
    let ddl_changed = pi.ddl_changed_index.as_ref();

    for idx in orig_indices {
        match ddl_changed.and_then(|m| m.get(&idx.id)) {
            None => {
                // Untouched index.
                let mut cloned_idx = idx.as_ref().clone();
                if changes_are_public {
                    adding_definition_indices.push(Arc::clone(idx));
                    cloned_idx.state = StateWriteOnly;
                    dropping_definition_indices.push(Arc::new(cloned_idx));
                } else {
                    dropping_definition_indices.push(Arc::clone(idx));
                    cloned_idx.state = pi.ddl_state;
                    adding_definition_indices.push(Arc::new(cloned_idx));
                }
            }
            Some(true) => {
                adding_definition_indices.push(Arc::clone(idx));
            }
            Some(false) => {
                dropping_definition_indices.push(Arc::clone(idx));
            }
        }
    }

    let drop_map: HashSet<i64> = pi
        .dropping_definitions
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .map(|d| d.id)
        .collect();
    let add_map: HashSet<i64> = pi
        .adding_definitions
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .map(|d| d.id)
        .collect();

    let defs = pi.definitions.as_deref().unwrap_or(&[]);
    let mut double_write_partitions = HashSet::new();
    let mut partitions: HashMap<i64, Arc<Partition>> = HashMap::with_capacity(defs.len());

    for p in defs {
        let idx_slice: &[Arc<IndexInfo>] = if drop_map.contains(&p.id) {
            &dropping_definition_indices
        } else if add_map.contains(&p.id) {
            &adding_definition_indices
        } else {
            orig_indices
        };
        let part_common = init_table_common_with_indices_slice(
            tbl_info,
            p.id,
            common.columns.clone(),
            common.allocators(),
            idx_slice,
        )?;
        partitions.insert(
            p.id,
            Arc::new(Partition {
                common: part_common,
            }),
        );
    }

    match pi.ddl_action {
        ActionTruncateTablePartition => {
            for def in pi.dropping_definitions.as_deref().unwrap_or(&[]) {
                let part = init_partition(tbl_info, &common, orig_indices, def)?;
                partitions.insert(def.id, Arc::new(part));
            }
        }
        ActionReorganizePartition | ActionRemovePartitioning | ActionAlterTablePartitioning => {
            if pi.ddl_state == StateDeleteReorganization || pi.ddl_state == StatePublic {
                for def in pi.dropping_definitions.as_deref().unwrap_or(&[]) {
                    let part =
                        init_partition(tbl_info, &common, &dropping_definition_indices, def)?;
                    partitions.insert(def.id, Arc::new(part));
                    double_write_partitions.insert(def.id);
                }
            } else {
                for def in pi.adding_definitions.as_deref().unwrap_or(&[]) {
                    let part = init_partition(tbl_info, &common, &adding_definition_indices, def)?;
                    partitions.insert(def.id, Arc::new(part));
                    double_write_partitions.insert(def.id);
                }
            }
        }
        _ => {}
    }

    let mem_size = compute_partitioned_table_mem_size(
        &common,
        &partitions,
        &eval_buffer_types,
        eval_buffer_types.capacity(),
        &double_write_partitions,
        partition_expr_cell.get(),
    );

    Ok(Arc::new(PartitionedTableImpl {
        common,
        partition_expr: partition_expr_cell,
        partitions,
        eval_buffer_types,
        double_write_partitions,
        mem_size,
    }))
}

/// Estimates the heap allocation of a `std::collections::HashMap` / `HashSet` (`hashbrown`)
/// backing buffer with `capacity` usable slots.
// glue: A3 (hashbrown backing table estimate)
#[inline]
fn hash_table_heap<T>(capacity: usize) -> usize {
    if capacity == 0 {
        return 0;
    }
    // hashbrown allocates power-of-two buckets at 7/8 max load (min 4 buckets for cap <= 3;
    // 8 buckets for cap <= 7), plus 1 control byte per bucket and a 16-byte SIMD group pad.
    let buckets = if capacity < 8 {
        (capacity + 1).next_power_of_two().max(4)
    } else {
        ((capacity * 8) / 7).next_power_of_two()
    };
    let align = std::mem::align_of::<T>().max(16);
    let data_bytes = buckets * std::mem::size_of::<T>();
    let ctrl_bytes = buckets + 16;
    (data_bytes + ctrl_bytes).div_ceil(align) * align
}

/// Estimates the owned heap footprint of an eagerly built [`PartitionExpr`] by walking
/// `upper_bounds`, `expr`, `orig_expr`, and pruning structures deeply while deduplicating
/// shared `Arc` pointers (`Expr`, `Column`, `FieldType`, `FieldName`, `BuildContextRef`).
// glue: A3 (deep PartitionExpr heap accounting when built eagerly at table construction)
fn partition_expr_mem_size(pe: &PartitionExpr) -> usize {
    use std::mem::size_of;
    use tidb_expression::expression::{column_ref_heap_size, expr_ref_heap_size};
    const ARC_OVERHEAD: usize = 16;

    #[inline]
    fn cistr_heap(c: &CIStr) -> usize {
        c.o.capacity() + c.l.capacity()
    }
    #[inline]
    fn field_name_ref_heap(name: &Arc<FieldName>, seen_arcs: &mut HashSet<usize>) -> usize {
        if !seen_arcs.insert(Arc::as_ptr(name) as usize) {
            return 0;
        }
        size_of::<FieldName>()
            + ARC_OVERHEAD
            + cistr_heap(&name.orig_tbl_name)
            + cistr_heap(&name.orig_col_name)
            + cistr_heap(&name.db_name)
            + cistr_heap(&name.tbl_name)
            + cistr_heap(&name.col_name)
            + name.raw_col_name.as_ref().map_or(0, Vec::capacity)
    }

    let mut seen_arcs: HashSet<usize> = HashSet::new();
    let mut n = size_of::<PartitionExpr>()
        + ARC_OVERHEAD
        + pe.upper_bounds.capacity() * size_of::<ExprRef>()
        + pe.column_offset.capacity() * size_of::<usize>();
    for ub in &pe.upper_bounds {
        n += expr_ref_heap_size(ub, &mut seen_arcs);
    }
    if let Some(orig) = &pe.orig_expr {
        n += size_of::<ast::Expr>() + ARC_OVERHEAD + orig.heap_size();
    }
    if let Some(e) = &pe.expr {
        n += expr_ref_heap_size(e, &mut seen_arcs);
    }
    if let Some(fk) = &pe.for_key_pruning {
        n += fk.key_part_cols.capacity() * size_of::<Arc<Column>>();
        for col in &fk.key_part_cols {
            n += column_ref_heap_size(col, &mut seen_arcs);
        }
    }
    if let Some(fr) = &pe.for_range_pruning {
        n += fr.less_than.capacity() * size_of::<i64>();
    }
    if let Some(frc) = &pe.for_range_columns_pruning {
        n += frc.less_than.capacity() * size_of::<Vec<Option<ExprRef>>>();
        for row in &frc.less_than {
            n += row.capacity() * size_of::<Option<ExprRef>>();
            for e in row.iter().flatten() {
                n += expr_ref_heap_size(e, &mut seen_arcs);
            }
        }
    }
    if let Some(fl) = &pe.for_list_pruning {
        if let Some(le) = &fl.locate_expr {
            n += expr_ref_heap_size(le, &mut seen_arcs);
        }
        if let Some(pe_expr) = &fl.prune_expr {
            n += expr_ref_heap_size(pe_expr, &mut seen_arcs);
        }
        n += fl.prune_expr_cols.capacity() * size_of::<Arc<Column>>();
        for col in &fl.prune_expr_cols {
            n += column_ref_heap_size(col, &mut seen_arcs);
        }
        n += crate::table::btree_map_nodes_heap::<u64, usize>(fl.value_to_partition_idx.len());
        n += fl.col_prunes.capacity() * size_of::<ForListColumnPruning>();
        for cp in &fl.col_prunes {
            n += column_ref_heap_size(&cp.expr_col, &mut seen_arcs);
            if let Some(elems) = cp.value_tp.get_elems() {
                n += elems.len() * (size_of::<Vec<u8>>() + size_of::<bool>());
                for e in elems {
                    n += e.capacity();
                }
            }
            // Shared `BuildContextRef` (`exprstatic::ExprContext` + `EvalContext` + internal
            // `TimeOnce`/`EvalWarnSink`/string fields), counted once per unique `Arc`.
            let ctx_ptr = Arc::as_ptr(&cp.ctx) as *const () as usize;
            if seen_arcs.insert(ctx_ptr) {
                n += size_of::<tidb_sessionctx::exprstatic::ExprContext>()
                    + ARC_OVERHEAD
                    + size_of::<tidb_sessionctx::exprstatic::EvalContext>()
                    + ARC_OVERHEAD
                    + 512;
            }
            n += cp.schema.columns.capacity() * size_of::<Arc<Column>>();
            for col in &cp.schema.columns {
                n += column_ref_heap_size(col, &mut seen_arcs);
            }
            n += cp.names.capacity() * size_of::<Arc<FieldName>>();
            for name in &cp.names {
                n += field_name_ref_heap(name, &mut seen_arcs);
            }
            n += hash_table_heap::<(Vec<u8>, ListPartitionLocation)>(cp.value_map.capacity());
            for (k, loc) in &cp.value_map {
                n += k.capacity() + loc.0.capacity() * size_of::<ListPartitionGroup>();
                for g in &loc.0 {
                    n += g.group_idxs.capacity() * size_of::<isize>();
                }
            }
            n += crate::table::btree_map_nodes_heap::<Vec<u8>, ListPartitionLocation>(
                cp.sorted.len(),
            );
            for (k, loc) in &cp.sorted {
                n += k.capacity() + loc.0.capacity() * size_of::<ListPartitionGroup>();
                for g in &loc.0 {
                    n += g.group_idxs.capacity() * size_of::<isize>();
                }
            }
        }
    }
    n
}

/// Computes the total owned heap size of a [`PartitionedTableImpl`] once at construction so
/// `Table::mem_size()` is O(1) and immutable (matching SIEVE insert/evict accounting).
///
/// In production (`tidb-server` / `tidb-planner`), `BuildSimpleExpr` is registered before
/// tables are loaded so `partition_expr` is eagerly built and charged here. When
/// `BuildSimpleExpr` is unregistered (lower-rank `tidb-infoschema` tests), `partition_expr`
/// starts empty (0 bytes) and any later lazy initialization does not mutate `mem_size`.
// glue: A3 (complete partitioned-table heap accounting without double-counting shared Arcs)
fn compute_partitioned_table_mem_size(
    common: &TableCommon,
    partitions: &HashMap<i64, Arc<Partition>>,
    eval_buffer_types: &[FieldType],
    eval_buffer_cap: usize,
    double_write_partitions: &HashSet<i64>,
    partition_expr: Option<&Result<Option<Arc<PartitionExpr>>, Error>>,
) -> u64 {
    use std::mem::size_of;

    let mut n = common.mem_size() as usize
        + size_of::<PartitionedTableImpl>().saturating_sub(size_of::<TableCommon>())
        + hash_table_heap::<(i64, Arc<Partition>)>(partitions.capacity())
        + eval_buffer_cap * size_of::<FieldType>()
        + hash_table_heap::<i64>(double_write_partitions.capacity());

    // `eval_buffer_types` is built with `Vec::with_capacity(num_cols)` and exact length, plus
    // optional `FieldType.elems` buffers on ENUM/SET columns.
    for ft in eval_buffer_types {
        if let Some(elems) = ft.get_elems() {
            n += elems.len() * (size_of::<Vec<u8>>() + size_of::<bool>());
            for e in elems {
                n += e.capacity();
            }
        }
    }

    // Each child `Partition` shares `meta` (`Arc<TableInfo>`) and per-column `Arc<Column>`
    // pointees with `common`; charge only each partition's own shell, column-cache `Vec`s,
    // per-partition `IndexImpl`s, and key prefixes.
    let part_extra = size_of::<Partition>().saturating_sub(size_of::<TableCommon>());
    for p in partitions.values() {
        n += p.common.partition_owned_mem_size() + part_extra;
    }

    if let Some(Ok(Some(pe))) = partition_expr {
        n += partition_expr_mem_size(pe);
    }

    n as u64
}

// go: initPartition L2 (M-SHARE: passes index slice without mutating TableInfo per N13)
fn init_partition(
    tbl_info: &Arc<TableInfo>,
    parent_common: &TableCommon,
    indices: &[Arc<IndexInfo>],
    def: &PartitionDefinition,
) -> Result<Partition, Error> {
    let part_common = init_table_common_with_indices_slice(
        tbl_info,
        def.id,
        parent_common.columns.clone(),
        parent_common.allocators(),
        indices,
    )?;
    Ok(Partition {
        common: part_common,
    })
}

/// NewPartitionExprBuildCtx returns a context to build partition expression.
// go: NewPartitionExprBuildCtx L1
pub fn new_partition_expr_build_ctx() -> BuildContextRef {
    let mut err_levels = LevelMap::default();
    err_levels[ErrGroupTruncate.0 as usize] = LevelIgnore;
    let eval_ctx = new_eval_context(vec![
        with_sql_mode(ModeAllowInvalidDates),
        with_type_flags(
            StrictFlags
                .with_ignore_truncate_err(true)
                .with_ignore_zero_date_err(true)
                .with_ignore_zero_in_date(true)
                .with_ignore_invalid_date_err(true),
        ),
        with_err_level_map(err_levels),
    ]);
    new_expr_context(vec![with_eval_ctx(eval_ctx)])
}

// go: newPartitionExpr L1
pub fn new_partition_expr(
    tbl_info: &TableInfo,
    tp: PartitionType,
    expr: &str,
    part_cols: &[CIStr],
    defs: &[PartitionDefinition],
) -> Result<Option<PartitionExpr>, Error> {
    let ctx = new_partition_expr_build_ctx();
    let db_name = CIStr::new(&ctx.get_eval_ctx().current_db());
    let col_infos: Vec<&tidb_model::ColumnInfo> = tbl_info
        .cols()
        .into_iter()
        .flatten()
        .map(Arc::as_ref)
        .collect();
    let (columns, names_vec) =
        column_infos_to_columns_and_names(&ctx, &db_name, &tbl_info.name, &col_infos, tbl_info)?;
    let names: Vec<Arc<FieldName>> = names_vec.into_iter().map(Arc::new).collect();
    match tp {
        PartitionTypeNone => Ok(None),
        PartitionTypeRange => {
            generate_range_partition_expr(&ctx, expr, part_cols, defs, &columns, &names).map(Some)
        }
        PartitionTypeHash => generate_hash_partition_expr(&ctx, expr, &columns, &names).map(Some),
        PartitionTypeKey => {
            generate_key_partition_expr(&ctx, expr, part_cols, &columns, &names).map(Some)
        }
        PartitionTypeList => {
            generate_list_partition_expr(&ctx, tbl_info, expr, part_cols, defs, &columns, &names)
                .map(Some)
        }
        _ => unreachable!("unknown partition type: {:?}", tp),
    }
}

/// PartitionExpr is the partition definition expressions.
#[derive(Clone)]
pub struct PartitionExpr {
    /// UpperBounds: (x < y1); (x < y2); (x < y3), used by locatePartition.
    pub upper_bounds: Vec<ExprRef>,
    /// OrigExpr is the partition expression ast used in point get.
    pub orig_expr: Option<Arc<ast::Expr>>,
    /// Expr is the hash / range / list partition expression.
    pub expr: Option<ExprRef>,
    /// Used in the key partition.
    pub for_key_pruning: Option<ForKeyPruning>,
    /// Used in the range pruning process.
    pub for_range_pruning: Option<ForRangePruning>,
    /// Used in the range column pruning process.
    pub for_range_columns_pruning: Option<ForRangeColumnsPruning>,
    /// ColumnOffset is the offsets of partition columns.
    pub column_offset: Vec<usize>,
    /// Used in the list / list columns pruning process.
    pub for_list_pruning: Option<ForListPruning>,
}

impl PartitionExpr {
    /// GetPartColumnsForKeyPartition is used to get partition columns for key partition table.
    // go: PartitionExpr.GetPartColumnsForKeyPartition L1
    pub fn get_part_columns_for_key_partition(
        &self,
        columns: &[Arc<Column>],
    ) -> (Vec<Arc<Column>>, Vec<isize>) {
        let mut part_cols = Vec::with_capacity(self.column_offset.len());
        let mut col_len = Vec::with_capacity(self.column_offset.len());
        for (i, &offset) in self.column_offset.iter().enumerate() {
            let mut col = (*columns[offset]).clone();
            col.index = i as isize;
            col_len.push(col.ret_type.get_flen());
            part_cols.push(Arc::new(col));
        }
        (part_cols, col_len)
    }

    // go: PartitionExpr.locateListPartition L1
    pub fn locate_list_partition(
        &self,
        ctx: &dyn EvalContext,
        r: &[Datum],
    ) -> Result<isize, Error> {
        let lp = self
            .for_list_pruning
            .as_ref()
            .expect("list partition table must have ForListPruning");
        if lp.col_prunes.is_empty() {
            return lp.locate_list_partition_by_row(ctx, r);
        }
        let tc = ctx.type_ctx();
        let ec = ctx.err_ctx();
        lp.locate_list_columns_partition_by_row(&tc, &ec, r)
    }
}

/// ForKeyPruning is used for key partition pruning.
#[derive(Clone, Default)]
pub struct ForKeyPruning {
    pub key_part_cols: Vec<Arc<Column>>,
}

impl ForKeyPruning {
    /// LocateKeyPartition is the common interface used to locate the destination partition.
    // go: ForKeyPruning.LocateKeyPartition L1
    pub fn locate_key_partition(&self, num_parts: u64, r: &[Datum]) -> Result<isize, Error> {
        let mut buf = Vec::new();
        for col in &self.key_part_cols {
            let val = &r[col.index as usize];
            if val.kind() == KindNull {
                buf.push(0u8);
            } else {
                let data = val.to_hash_key()?;
                buf.extend_from_slice(&data);
            }
        }
        let sum = crc32::checksum_ieee(&buf);
        Ok((sum % (num_parts as u32)) as isize)
    }
}

// go: initEvalBufferType L1
fn init_eval_buffer_type(t: &TableCommon) -> Vec<FieldType> {
    let mut has_extra_handle = false;
    let writable = t.writable_cols();
    let mut num_cols = writable.len();
    if !t.meta().pk_is_handle {
        has_extra_handle = true;
        num_cols += 1;
    }
    let mut eval_buffer_types = Vec::with_capacity(num_cols);
    for col in writable {
        eval_buffer_types.push(col.field_type.clone());
    }
    if has_extra_handle {
        eval_buffer_types.push(new_field_type(TypeLonglong));
    }
    eval_buffer_types
}

// go: initEvalBuffer L1
fn init_eval_buffer(types: &[FieldType]) -> MutRow {
    mut_row_from_types(types)
}

/// ForRangeColumnsPruning is used for range columns partition pruning.
#[derive(Clone, Default)]
pub struct ForRangeColumnsPruning {
    /// LessThan contains expressions for `[Partition][column]`. `None` means `MAXVALUE`.
    pub less_than: Vec<Vec<Option<ExprRef>>>,
}

// go: dataForRangeColumnsPruning L1
fn data_for_range_columns_pruning(
    ctx: &BuildContextRef,
    defs: &[PartitionDefinition],
    schema: &Schema,
    names: &[Arc<FieldName>],
    col_offsets: &[usize],
) -> Result<ForRangeColumnsPruning, Error> {
    let mut less_than = Vec::with_capacity(defs.len());
    for def in defs {
        let def_lt = def.less_than.as_deref().unwrap_or(&[]);
        let mut less_than_cols = Vec::with_capacity(def_lt.len());
        for (j, lt_str) in def_lt.iter().enumerate() {
            if lt_str.eq_ignore_ascii_case("MAXVALUE") {
                less_than_cols.push(None);
                // No column after MAXVALUE matters.
                break;
            }
            let mut tmp = parse_simple_expr_with_names(ctx, lt_str, Some(schema), Some(names))?;
            if tmp.as_constant().is_none() {
                return Err(ErrPartitionConstDomain.clone());
            }
            let col_tp = &schema.columns[col_offsets[j]].ret_type;
            if matches!(col_tp.get_type(), TypeDatetime | TypeDate) {
                tmp = build_cast_function(ctx.as_ref(), tmp, (**col_tp).clone())?;
            }
            less_than_cols.push(Some(tmp));
        }
        less_than.push(less_than_cols);
    }
    Ok(ForRangeColumnsPruning { less_than })
}

// go: parseSimpleExprWithNames L1
pub fn parse_simple_expr_with_names(
    ctx: &BuildContextRef,
    expr_str: &str,
    schema: Option<&Schema>,
    names: Option<&[Arc<FieldName>]>,
) -> Result<ExprRef, Error> {
    let expr_node = parse_expr(expr_str)?;
    let opts = BuildOptions::with_input_schema_and_names(schema, names, None);
    build_simple_expr(ctx, &expr_node, &opts)
}

/// Go `ListPartitionGroup`: indicates the group index of a column value in a partition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListPartitionGroup {
    pub part_idx: usize,
    pub group_idxs: Vec<isize>,
}

impl ListPartitionGroup {
    // go: ListPartitionGroup.intersect L1
    fn intersect(&mut self, other_pg: &ListPartitionGroup) -> bool {
        if self.part_idx != other_pg.part_idx {
            return false;
        }
        let mut group_idxs = Vec::new();
        for &gidx in &other_pg.group_idxs {
            if self.find_group_idx(gidx) {
                group_idxs.push(gidx);
            }
        }
        self.group_idxs = group_idxs;
        !self.group_idxs.is_empty()
    }

    // go: ListPartitionGroup.union L1
    fn union(&mut self, other_pg: &ListPartitionGroup) {
        if self.part_idx != other_pg.part_idx {
            return;
        }
        self.group_idxs.extend_from_slice(&other_pg.group_idxs);
    }

    // go: ListPartitionGroup.findGroupIdx L1
    fn find_group_idx(&self, group_idx: isize) -> bool {
        self.group_idxs.contains(&group_idx)
    }
}

/// Go `ListPartitionLocation`: partition locations for a column value in `LIST COLUMNS`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ListPartitionLocation(pub Vec<ListPartitionGroup>);

impl ListPartitionLocation {
    /// IsEmpty returns true if the ListPartitionLocation is empty.
    // go: ListPartitionLocation.IsEmpty L1
    pub fn is_empty(&self) -> bool {
        for pg in &self.0 {
            if !pg.group_idxs.is_empty() {
                return false;
            }
        }
        true
    }

    // go: ListPartitionLocation.findByPartitionIdx L1
    fn find_by_partition_idx(&self, part_idx: usize) -> Option<usize> {
        self.0.iter().position(|p| p.part_idx == part_idx)
    }
}

/// Go `listPartitionLocationHelper`: unions and intersects [`ListPartitionLocation`]s.
#[derive(Clone, Debug, Default)]
pub struct ListPartitionLocationHelper {
    initialized: bool,
    location: ListPartitionLocation,
}

/// NewListPartitionLocationHelper returns a new [`ListPartitionLocationHelper`].
// go: NewListPartitionLocationHelper L1
pub fn new_list_partition_location_helper() -> ListPartitionLocationHelper {
    ListPartitionLocationHelper::default()
}

impl ListPartitionLocationHelper {
    /// GetLocation gets the list partition location.
    // go: listPartitionLocationHelper.GetLocation L1
    pub fn get_location(&self) -> &ListPartitionLocation {
        &self.location
    }

    /// Consumes the helper and returns the accumulated location.
    // glue: Rust ownership helper for ListPartitionLocationHelper
    pub fn into_location(self) -> ListPartitionLocation {
        self.location
    }

    /// UnionPartitionGroup unions with the list-partition-value-group.
    // go: listPartitionLocationHelper.UnionPartitionGroup L1
    pub fn union_partition_group(&mut self, pg: &ListPartitionGroup) {
        match self.location.find_by_partition_idx(pg.part_idx) {
            None => {
                self.location.0.push(ListPartitionGroup {
                    part_idx: pg.part_idx,
                    group_idxs: pg.group_idxs.clone(),
                });
            }
            Some(idx) => {
                self.location.0[idx].union(pg);
            }
        }
    }

    /// Union unions with the other location.
    // go: listPartitionLocationHelper.Union L1
    pub fn union(&mut self, location: &ListPartitionLocation) {
        for pg in &location.0 {
            self.union_partition_group(pg);
        }
    }

    /// Intersect intersects with other location.
    // go: listPartitionLocationHelper.Intersect L1
    pub fn intersect(&mut self, location: &ListPartitionLocation) -> bool {
        if !self.initialized {
            self.initialized = true;
            self.location = location.clone();
            return true;
        }
        let mut curr_pgs = std::mem::take(&mut self.location);
        let mut remain_pgs = Vec::with_capacity(location.0.len());
        for pg in &location.0 {
            let Some(idx) = curr_pgs.find_by_partition_idx(pg.part_idx) else {
                continue;
            };
            if !curr_pgs.0[idx].intersect(pg) {
                continue;
            }
            remain_pgs.push(curr_pgs.0[idx].clone());
        }
        self.location = ListPartitionLocation(remain_pgs);
        !self.location.0.is_empty()
    }
}

// Go `btreeListColumnItem` (represented directly as `(Vec<u8>, ListPartitionLocation)` in
// `BTreeMap<Vec<u8>, ListPartitionLocation>` for exact byte-lexicographic ordering).
// go: newBtreeListColumnItem L2 (BTreeMap<Vec<u8>, ListPartitionLocation> replaces google/btree)
// go: newBtreeListColumnSearchItem L2 (BTreeMap key lookup replaces search wrapper)
// go: btreeListColumnItem.Less L2 (Vec<u8> Ord matches Go string byte comparison)
// go: lessBtreeListColumnItem L2 (Vec<u8> Ord matches Go string byte comparison)

/// ForListColumnPruning is used for `LIST COLUMNS` partition pruning.
#[derive(Clone)]
pub struct ForListColumnPruning {
    pub expr_col: Arc<Column>,
    pub value_tp: FieldType,
    value_map: HashMap<Vec<u8>, ListPartitionLocation>,
    sorted: BTreeMap<Vec<u8>, ListPartitionLocation>,
    ctx: BuildContextRef,
    schema: Schema,
    names: Vec<Arc<FieldName>>,
    col_idx: usize,
    /// Catch-all `DEFAULT` partition ID (0 if none).
    default_part_id: i64,
}

impl ForListColumnPruning {
    // go: ForListColumnPruning.buildPartitionValueMapAndSorted L1
    fn build_partition_value_map_and_sorted(
        &mut self,
        defs: &[PartitionDefinition],
    ) -> Result<(), Error> {
        if !self.value_map.is_empty() {
            return Ok(());
        }
        self.build_list_partition_value_map_and_sorted(defs)
    }

    /// HasDefault returns true if the partition has the DEFAULT value.
    // go: ForListColumnPruning.HasDefault L1
    pub fn has_default(&self) -> bool {
        self.default_part_id > 0
    }

    /// RebuildPartitionValueMapAndSorted rebuilds list columns partition value map for the specified column.
    // go: ForListColumnPruning.RebuildPartitionValueMapAndSorted L1
    pub fn rebuild_partition_value_map_and_sorted(
        &mut self,
        defs: &[PartitionDefinition],
    ) -> Result<(), Error> {
        self.value_map.clear();
        self.sorted.clear();
        self.build_list_partition_value_map_and_sorted(defs)
    }

    // go: ForListColumnPruning.buildListPartitionValueMapAndSorted L1
    fn build_list_partition_value_map_and_sorted(
        &mut self,
        defs: &[PartitionDefinition],
    ) -> Result<(), Error> {
        'defs: for (partition_idx, def) in defs.iter().enumerate() {
            let in_values = def.in_values.as_deref().unwrap_or(&[]);
            for (group_idx, vs_opt) in in_values.iter().enumerate() {
                let vs = vs_opt.as_deref().unwrap_or(&[]);
                if vs.len() == 1 && vs[0] == "DEFAULT" {
                    self.default_part_id = def.id;
                    continue 'defs;
                }
                let key_bytes = self.gen_const_expr_key(&vs[self.col_idx])?;
                if let Some(location) = self.value_map.get_mut(&key_bytes)
                    && let Some(idx) = location.find_by_partition_idx(partition_idx)
                {
                    location.0[idx].group_idxs.push(group_idx as isize);
                    // Keep `sorted` in sync with updated group_idxs.
                    self.sorted.insert(key_bytes, location.clone());
                    continue;
                }
                let entry = self.value_map.entry(key_bytes.clone()).or_default();
                entry.0.push(ListPartitionGroup {
                    part_idx: partition_idx,
                    group_idxs: vec![group_idx as isize],
                });
                self.sorted.insert(key_bytes, entry.clone());
            }
        }
        Ok(())
    }

    // go: ForListColumnPruning.genConstExprKey L1
    fn gen_const_expr_key(&self, expr_str: &str) -> Result<Vec<u8>, Error> {
        let expr = parse_simple_expr_with_names(
            &self.ctx,
            expr_str,
            Some(&self.schema),
            Some(&self.names),
        )?;
        let eval_ctx = self.ctx.get_eval_ctx();
        let v = expr.eval(eval_ctx.as_ref(), &EvalState::new(), Row::default())?;
        let tc = eval_ctx.type_ctx();
        let ec = eval_ctx.err_ctx();
        self.gen_key(&tc, &ec, &v)
    }

    // go: ForListColumnPruning.genKey L1
    fn gen_key(&self, tc: &TypeContext, ec: &errctx::Context, v: &Datum) -> Result<Vec<u8>, Error> {
        let mut v_owned = v.clone();
        let (converted, err) = v_owned.convert_to(tc, &self.value_tp);
        err?;
        let mut val_byte = Vec::new();
        let loc = tc.location();
        let err = key_codec::encode_key(&loc, &mut val_byte, &[converted]);
        if let Err(e) = err {
            ec.handle_error(e)?;
        }
        Ok(val_byte)
    }

    /// LocatePartition locates partition by the column value.
    // go: ForListColumnPruning.LocatePartition L1
    pub fn locate_partition(
        &self,
        tc: &TypeContext,
        ec: &errctx::Context,
        v: &Datum,
    ) -> Result<ListPartitionLocation, Error> {
        let key = self.gen_key(tc, ec, v)?;
        Ok(self.value_map.get(&key).cloned().unwrap_or_default())
    }

    /// LocateRanges locates partition ranges by the column range.
    // go: ForListColumnPruning.LocateRanges L1
    pub fn locate_ranges(
        &self,
        tc: &TypeContext,
        ec: &errctx::Context,
        r: &Range,
        default_part_idx: isize,
    ) -> Result<Vec<ListPartitionLocation>, Error> {
        let col_tp = self.expr_col.get_type();
        let low_val = if r.low_val[0].kind() == KindMinNotNull {
            get_min_value(col_tp)
        } else {
            r.low_val[0].clone()
        };
        let high_val = if r.high_val[0].kind() == KindMaxValue {
            get_max_value(col_tp)
        } else {
            r.high_val[0].clone()
        };

        let mut low_key = if col_tp.eval_type() == ETString && r.low_val[0].kind() == KindMinNotNull
        {
            low_val.get_bytes().to_vec()
        } else {
            self.gen_key(tc, ec, &low_val)?
        };

        let mut high_key = if col_tp.eval_type() == ETString && r.high_val[0].kind() == KindMaxValue
        {
            high_val.get_bytes().to_vec()
        } else {
            self.gen_key(tc, ec, &high_val)?
        };

        if r.low_exclude {
            low_key = Key::from(low_key).prefix_next().to_vec();
        }
        if !r.high_exclude {
            high_key = Key::from(high_key).prefix_next().to_vec();
        }

        let mut locations = Vec::with_capacity(self.sorted.len());
        if low_key < high_key {
            for (_, loc) in self.sorted.range(low_key..high_key) {
                locations.push(loc.clone());
            }
        }
        if self.has_default() && default_part_idx >= 0 {
            locations.push(ListPartitionLocation(vec![ListPartitionGroup {
                part_idx: default_part_idx as usize,
                group_idxs: vec![-1], // Special group!
            }]));
        }
        Ok(locations)
    }
}

/// ForListPruning is used for list / list columns partition pruning.
#[derive(Clone)]
pub struct ForListPruning {
    /// LocateExpr uses to locate list partition by row.
    pub locate_expr: Option<ExprRef>,
    /// PruneExpr uses to prune list partition in partition pruner.
    pub prune_expr: Option<ExprRef>,
    /// PruneExprCols is the columns of PruneExpr, with duplicates removed.
    pub prune_expr_cols: Vec<Arc<Column>>,
    /// valueToPartitionIdxBTree: encoded column value -> partition idx.
    value_to_partition_idx: BTreeMap<u64, usize>,
    /// nullPartitionIdx is the partition idx for NULL (-1 if none).
    pub null_partition_idx: isize,
    /// defaultPartitionIdx is the partition idx for DEFAULT (-1 if none).
    pub default_partition_idx: isize,
    /// For LIST COLUMNS partition pruning.
    pub col_prunes: Vec<ForListColumnPruning>,
}

impl Default for ForListPruning {
    // glue: Rust Default impl (initializes nullable partition indices to -1)
    fn default() -> Self {
        Self {
            locate_expr: None,
            prune_expr: None,
            prune_expr_cols: Vec::new(),
            value_to_partition_idx: BTreeMap::new(),
            null_partition_idx: -1,
            default_partition_idx: -1,
            col_prunes: Vec::new(),
        }
    }
}

impl ForListPruning {
    /// Clone a copy of ForListPruning.
    // go: ForListPruning.Clone L1
    pub fn clone_pruner(&self) -> Self {
        self.clone()
    }

    // go: ForListPruning.buildListPruner L1
    fn build_list_pruner(
        &mut self,
        ctx: &BuildContextRef,
        expr_str: &str,
        defs: &[PartitionDefinition],
        expr_cols: Vec<Arc<Column>>,
        columns: &[Arc<Column>],
        names: &[Arc<FieldName>],
    ) -> Result<(), Error> {
        let schema = new_schema(columns.to_vec());
        let expr = match parse_simple_expr_with_names(ctx, expr_str, Some(&schema), Some(names)) {
            Ok(e) => e,
            Err(err) => {
                log_error!(
                    "wrong table partition expression",
                    "expression" => expr_str,
                    "error" => &err
                );
                return Err(err);
            }
        };
        self.locate_expr = Some(Arc::clone(&expr));
        self.prune_expr_cols = expr_cols;
        let prune_expr = rewrite_column_indices_for_list(&expr, &self.prune_expr_cols)?;
        self.prune_expr = Some(prune_expr);
        self.build_list_partition_value_map(ctx, defs, &schema, names)
    }

    // go: ForListPruning.buildListColumnsPruner L1
    fn build_list_columns_pruner(
        &mut self,
        ctx: &BuildContextRef,
        tbl_info: &TableInfo,
        part_cols: &[CIStr],
        defs: &[PartitionDefinition],
        columns: &[Arc<Column>],
        names: &[Arc<FieldName>],
    ) -> Result<(), Error> {
        let schema = new_schema(columns.to_vec());
        let mut col_prunes = Vec::with_capacity(part_cols.len());
        self.default_partition_idx = -1;
        let tbl_cols = tbl_info.columns.as_deref().unwrap_or(&[]);
        for (col_idx, part_col) in part_cols.iter().enumerate() {
            let Some(col_info) = tidb_model::find_column_info(tbl_cols, &part_col.l) else {
                return Err(ErrUnknownColumn.gen_with_stack_by_args(go_args![part_col.l.clone()]));
            };
            let idx = find_field_name_idx_by_col_name(names, &part_col.l);
            if idx < 0 {
                return Err(ErrUnknownColumn.gen_with_stack_by_args(go_args![part_col.l.clone()]));
            }
            let mut col_prune = ForListColumnPruning {
                ctx: Arc::clone(ctx),
                schema: schema.clone(),
                names: names.to_vec(),
                col_idx,
                expr_col: Arc::clone(&columns[idx as usize]),
                value_tp: col_info.field_type.clone(),
                value_map: HashMap::new(),
                sorted: BTreeMap::new(),
                default_part_id: 0,
            };
            col_prune.build_partition_value_map_and_sorted(defs)?;
            if col_prune.default_part_id > 0 {
                for (i, def) in defs.iter().enumerate() {
                    if def.id == col_prune.default_part_id {
                        if self.default_partition_idx >= 0
                            && (i as isize) != self.default_partition_idx
                        {
                            return Err(ErrUnknownPartition.clone());
                        }
                        self.default_partition_idx = i as isize;
                    }
                }
            }
            col_prunes.push(col_prune);
        }
        self.col_prunes = col_prunes;
        Ok(())
    }

    // go: ForListPruning.buildListPartitionValueMap L1
    fn build_list_partition_value_map(
        &mut self,
        ctx: &BuildContextRef,
        defs: &[PartitionDefinition],
        schema: &Schema,
        names: &[Arc<FieldName>],
    ) -> Result<(), Error> {
        self.value_to_partition_idx.clear();
        self.null_partition_idx = -1;
        self.default_partition_idx = -1;
        let prune_expr = self
            .prune_expr
            .as_ref()
            .expect("buildListPartitionValueMap requires prune_expr");
        let eval_ctx = ctx.get_eval_ctx();
        let is_unsigned = has_unsigned_flag(prune_expr.get_type(eval_ctx.as_ref()).get_flag());
        for (partition_idx, def) in defs.iter().enumerate() {
            for vs_opt in def.in_values.as_deref().unwrap_or(&[]) {
                let vs = vs_opt.as_deref().unwrap_or(&[]);
                if vs.is_empty() {
                    continue;
                }
                if vs[0].eq_ignore_ascii_case("DEFAULT") {
                    self.default_partition_idx = partition_idx as isize;
                    continue;
                }
                let expr = parse_simple_expr_with_names(ctx, &vs[0], Some(schema), Some(names))?;
                let v = expr.eval_int(eval_ctx.as_ref(), &EvalState::new(), Row::default())?;
                let Some(v) = v else {
                    self.null_partition_idx = partition_idx as isize;
                    continue;
                };
                let key = if is_unsigned {
                    v as u64
                } else {
                    encode_int_to_cmp_uint(v)
                };
                self.value_to_partition_idx.insert(key, partition_idx);
            }
        }
        Ok(())
    }

    /// LocatePartition locates partition by the column value.
    // go: ForListPruning.LocatePartition L1
    pub fn locate_partition(&self, ctx: &dyn EvalContext, value: i64, is_null: bool) -> isize {
        if is_null {
            if self.null_partition_idx >= 0 {
                return self.null_partition_idx;
            }
            return self.default_partition_idx;
        }
        let prune_expr = self
            .prune_expr
            .as_ref()
            .expect("LocatePartition requires prune_expr");
        let key = if has_unsigned_flag(prune_expr.get_type(ctx).get_flag()) {
            value as u64
        } else {
            encode_int_to_cmp_uint(value)
        };
        match self.value_to_partition_idx.get(&key) {
            Some(&idx) => idx as isize,
            None => self.default_partition_idx,
        }
    }

    /// LocatePartitionByRange locates partition by the range.
    /// Only could process `column op value` right now.
    // go: ForListPruning.LocatePartitionByRange L1
    pub fn locate_partition_by_range(
        &self,
        ctx: &dyn EvalContext,
        r: &Range,
    ) -> Result<HashSet<isize>, Error> {
        let mut idxs = HashSet::new();
        let prune_expr = self
            .prune_expr
            .as_ref()
            .expect("LocatePartitionByRange requires prune_expr");
        let prune_tp = prune_expr.get_type(ctx);

        let low_val = if r.low_val[0].kind() == KindMinNotNull {
            get_min_value(&prune_tp)
        } else {
            r.low_val[0].clone()
        };
        let high_val = if r.high_val[0].kind() == KindMaxValue {
            get_max_value(&prune_tp)
        } else {
            r.high_val[0].clone()
        };

        let high_row = mut_row_from_datums(&[high_val]);
        let Some(high_int64) = prune_expr.eval_int(ctx, &EvalState::new(), high_row.to_row())?
        else {
            return Err(errorf("Internal error, `r.HighVal` cannot be null", &[]));
        };

        let low_row = mut_row_from_datums(&[low_val]);
        let low_int64 = match prune_expr.eval_int(ctx, &EvalState::new(), low_row.to_row())? {
            Some(v) => v,
            None => {
                if !r.low_exclude && self.null_partition_idx != -1 {
                    idxs.insert(self.null_partition_idx);
                    0
                } else {
                    get_min_value(&prune_tp).get_int64()
                }
            }
        };

        let (low_key, high_key) = if has_unsigned_flag(prune_tp.get_flag()) {
            (low_int64 as u64, high_int64 as u64)
        } else {
            (
                encode_int_to_cmp_uint(low_int64),
                encode_int_to_cmp_uint(high_int64),
            )
        };

        if low_key < high_key {
            for (&k, &part_idx) in self.value_to_partition_idx.range(low_key..high_key) {
                if k == low_key && r.low_exclude {
                    continue;
                }
                idxs.insert(part_idx as isize);
            }
        }
        if !r.high_exclude
            && let Some(&part_idx) = self.value_to_partition_idx.get(&high_key)
        {
            idxs.insert(part_idx as isize);
        }
        idxs.insert(self.default_partition_idx);
        Ok(idxs)
    }

    // go: ForListPruning.locateListPartitionByRow L1
    fn locate_list_partition_by_row(
        &self,
        ctx: &dyn EvalContext,
        r: &[Datum],
    ) -> Result<isize, Error> {
        let locate_expr = self
            .locate_expr
            .as_ref()
            .expect("locateListPartitionByRow requires locate_expr");
        let row = mut_row_from_datums(r);
        let val = locate_expr.eval_int(ctx, &EvalState::new(), row.to_row())?;
        let (value, is_null) = match val {
            Some(v) => (v, false),
            None => (0, true),
        };
        let idx = self.locate_partition(ctx, value, is_null);
        if idx >= 0 {
            return Ok(idx);
        }
        if is_null {
            return Err(ErrNoPartitionForGivenValue.gen_with_stack_by_args(go_args!["NULL"]));
        }
        let value_msg = if has_unsigned_flag(locate_expr.get_type(ctx).get_flag()) {
            format!("{}", value as u64)
        } else {
            format!("{value}")
        };
        Err(ErrNoPartitionForGivenValue.gen_with_stack_by_args(go_args![value_msg]))
    }

    // go: ForListPruning.locateListColumnsPartitionByRow L1
    fn locate_list_columns_partition_by_row(
        &self,
        tc: &TypeContext,
        ec: &errctx::Context,
        r: &[Datum],
    ) -> Result<isize, Error> {
        let mut helper = new_list_partition_location_helper();
        for col_prune in &self.col_prunes {
            let location =
                col_prune.locate_partition(tc, ec, &r[col_prune.expr_col.index as usize])?;
            if !helper.intersect(&location) {
                break;
            }
        }
        let location = helper.get_location();
        if location.is_empty() {
            if self.default_partition_idx >= 0 {
                return Ok(self.default_partition_idx);
            }
            return Err(
                ErrNoPartitionForGivenValue.gen_with_stack_by_args(go_args!["from column_list"])
            );
        }
        Ok(location.0[0].part_idx as isize)
    }

    /// GetDefaultIdx returns the Default partition's index (-1 if none).
    // go: ForListPruning.GetDefaultIdx L1
    pub fn get_default_idx(&self) -> isize {
        self.default_partition_idx
    }
}

/// Rewrites `Column.index` inside an immutable expression tree to match `expr_cols` by
/// `UniqueID` (Go mutates `c.Index = idx` in `buildListPruner`).
// glue: immutable expression tree index rewrite replacing Go in-place c.Index mutation
fn rewrite_column_indices_for_list(
    expr: &ExprRef,
    expr_cols: &[Arc<Column>],
) -> Result<ExprRef, Error> {
    for c in extract_columns(expr) {
        if find_idx_by_col_unique_id(expr_cols, &c) < 0 {
            return Err(ErrUnknownColumn.gen_with_stack_by_args(go_args![c.orig_name.clone()]));
        }
    }
    let prune_schema = new_schema(expr_cols.to_vec());
    expr.resolve_indices(&prune_schema)
}

/// ForRangePruning is used for range partition pruning.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ForRangePruning {
    pub less_than: Vec<i64>,
    pub max_value: bool,
    pub unsigned: bool,
}

impl ForRangePruning {
    /// Compare is to be used in binary search to locate partition.
    // go: ForRangePruning.Compare L1
    pub fn compare(&self, ith: usize, v: i64, unsigned: bool) -> i32 {
        if ith == self.less_than.len().saturating_sub(1) && self.max_value {
            return 1;
        }
        if unsigned {
            return compare_unsigned(self.less_than[ith], v);
        }
        match self.less_than[ith].cmp(&v) {
            std::cmp::Ordering::Greater => 1,
            std::cmp::Ordering::Equal => 0,
            std::cmp::Ordering::Less => -1,
        }
    }
}

// go: dataForRangePruning L1
fn data_for_range_pruning(
    sctx: &BuildContextRef,
    defs: &[PartitionDefinition],
) -> Result<ForRangePruning, Error> {
    let mut max_value = false;
    let mut unsigned = false;
    let mut less_than = vec![0i64; defs.len()];
    for (i, def) in defs.iter().enumerate() {
        let lt_str = def
            .less_than
            .as_deref()
            .and_then(|v| v.first())
            .map(String::as_str)
            .unwrap_or("");
        if lt_str.eq_ignore_ascii_case("MAXVALUE") {
            max_value = true;
        } else {
            match lt_str.parse::<i64>() {
                Ok(v) => less_than[i] = v,
                Err(parse_err) => {
                    // Check unsigned overflow (`strconv.ErrRange`) just like Go.
                    if let Ok(u) = lt_str.parse::<u64>() {
                        less_than[i] = u as i64;
                        unsigned = true;
                    } else if let Some(val) = fix_old_version_partition_info(sctx, lt_str) {
                        less_than[i] = val;
                    } else {
                        log_error!("wrong partition definition", "less than" => lt_str);
                        return Err(tidb_base::errors::new(parse_err.to_string()));
                    }
                }
            }
        }
    }
    Ok(ForRangePruning {
        less_than,
        max_value,
        unsigned,
    })
}

// go: fixOldVersionPartitionInfo L1
fn fix_old_version_partition_info(sctx: &BuildContextRef, s: &str) -> Option<i64> {
    let tmp = parse_simple_expr_with_names(sctx, s, None, None).ok()?;
    let ret = tmp
        .eval_int(
            sctx.get_eval_ctx().as_ref(),
            &EvalState::new(),
            Row::default(),
        )
        .ok()??;
    Some(ret)
}

// go: rangePartitionExprStrings L1
fn range_partition_expr_strings(cols: &[CIStr], expr: &str) -> Vec<String> {
    if !cols.is_empty() {
        cols.iter()
            .map(|col| {
                String::from_utf8_lossy(&stringutil::escape(col.o.as_bytes(), SQLMode::default()))
                    .into_owned()
            })
            .collect()
    } else {
        vec![expr.to_owned()]
    }
}

// go: generateKeyPartitionExpr L1
fn generate_key_partition_expr(
    ctx: &BuildContextRef,
    expr: &str,
    part_cols: &[CIStr],
    columns: &[Arc<Column>],
    names: &[Arc<FieldName>],
) -> Result<PartitionExpr, Error> {
    let (_, part_columns, offset) =
        extract_partition_expr_columns(ctx, expr, part_cols, columns, names)?;
    Ok(PartitionExpr {
        upper_bounds: Vec::new(),
        orig_expr: None,
        expr: None,
        for_key_pruning: Some(ForKeyPruning {
            key_part_cols: part_columns,
        }),
        for_range_pruning: None,
        for_range_columns_pruning: None,
        column_offset: offset,
        for_list_pruning: None,
    })
}

// go: generateRangePartitionExpr L1
fn generate_range_partition_expr(
    ctx: &BuildContextRef,
    expr: &str,
    part_cols: &[CIStr],
    defs: &[PartitionDefinition],
    columns: &[Arc<Column>],
    names: &[Arc<FieldName>],
) -> Result<PartitionExpr, Error> {
    let schema = new_schema(columns.to_vec());
    let part_strs = range_partition_expr_strings(part_cols, expr);
    let locate_exprs = get_range_locate_exprs(ctx, defs, &part_strs, &schema, names)?;
    let (part_expr, _, offset) =
        extract_partition_expr_columns(ctx, expr, part_cols, columns, names)?;

    let mut ret = PartitionExpr {
        upper_bounds: locate_exprs,
        orig_expr: None,
        expr: None,
        for_key_pruning: None,
        for_range_pruning: None,
        for_range_columns_pruning: None,
        column_offset: offset.clone(),
        for_list_pruning: None,
    };

    if part_cols.is_empty() {
        let tmp = data_for_range_pruning(ctx, defs)?;
        ret.expr = part_expr;
        ret.for_range_pruning = Some(tmp);
    } else {
        let tmp = data_for_range_columns_pruning(ctx, defs, &schema, names, &offset)?;
        ret.for_range_columns_pruning = Some(tmp);
    }
    Ok(ret)
}

// go: getRangeLocateExprs L1
fn get_range_locate_exprs(
    ctx: &BuildContextRef,
    defs: &[PartitionDefinition],
    part_strs: &[String],
    schema: &Schema,
    names: &[Arc<FieldName>],
) -> Result<Vec<ExprRef>, Error> {
    let mut locate_exprs = Vec::with_capacity(defs.len());
    for def in defs {
        let def_lt = def.less_than.as_deref().unwrap_or(&[]);
        let expr_str = if def_lt
            .first()
            .is_some_and(|s| s.eq_ignore_ascii_case("MAXVALUE"))
        {
            "true".to_owned()
        } else {
            let mut max_value_found = false;
            let mut built = String::new();
            for j in 0..part_strs.len().saturating_sub(1) {
                if def_lt
                    .get(j + 1)
                    .is_some_and(|s| s.eq_ignore_ascii_case("MAXVALUE"))
                {
                    built = format!(
                        "(({}) <= ({}))",
                        part_strs[..=j].join(","),
                        def_lt[..=j].join(",")
                    );
                    max_value_found = true;
                    break;
                }
            }
            if !max_value_found {
                built = format!("(({}) < ({}))", part_strs.join(","), def_lt.join(","));
            }
            built
        };

        let expr = match parse_simple_expr_with_names(ctx, &expr_str, Some(schema), Some(names)) {
            Ok(e) => e,
            Err(err) => {
                log_error!(
                    "wrong table partition expression",
                    "expression" => &expr_str,
                    "error" => &err
                );
                return Err(err);
            }
        };
        locate_exprs.push(expr);
    }
    Ok(locate_exprs)
}

// go: getColumnsOffset L1
fn get_columns_offset(cols: &[Arc<Column>], columns: &[Arc<Column>]) -> Vec<usize> {
    let mut cols_offset = vec![0usize; cols.len()];
    for (i, col) in columns.iter().enumerate() {
        let idx = find_idx_by_col_unique_id(cols, col);
        if idx >= 0 {
            cols_offset[idx as usize] = i;
        }
    }
    cols_offset
}

// go: findIdxByColUniqueID L1
fn find_idx_by_col_unique_id(cols: &[Arc<Column>], col: &Column) -> isize {
    for (idx, c) in cols.iter().enumerate() {
        if c.unique_id == col.unique_id {
            return idx as isize;
        }
    }
    -1
}

type ExtractedPartExprCols = (Option<ExprRef>, Vec<Arc<Column>>, Vec<usize>);

// go: extractPartitionExprColumns L1
fn extract_partition_expr_columns(
    ctx: &BuildContextRef,
    expr: &str,
    part_cols: &[CIStr],
    columns: &[Arc<Column>],
    names: &[Arc<FieldName>],
) -> Result<ExtractedPartExprCols, Error> {
    let mut cols = Vec::new();
    let mut part_expr = None;
    if part_cols.is_empty() {
        if expr.is_empty() {
            return Err(tidb_base::errors::new(
                "expression should not be an empty string",
            ));
        }
        let schema = new_schema(columns.to_vec());
        let opts = BuildOptions::with_input_schema_and_names(Some(&schema), Some(names), None);
        let built = parse_simple_expr(ctx, expr, &opts)?;
        cols = extract_columns(&built);
        part_expr = Some(built);
    } else {
        for col in part_cols {
            let idx = find_field_name_idx_by_col_name(names, &col.l);
            assert!(idx >= 0, "should never happen");
            cols.push(Arc::clone(&columns[idx as usize]));
        }
    }
    let offset = get_columns_offset(&cols, columns);
    let mut dedup_cols: Vec<Arc<Column>> = Vec::with_capacity(cols.len());
    for col in &cols {
        if find_idx_by_col_unique_id(&dedup_cols, col) < 0 {
            dedup_cols.push(Arc::new((**col).clone()));
        }
    }
    Ok((part_expr, dedup_cols, offset))
}

// go: generateListPartitionExpr L1
fn generate_list_partition_expr(
    ctx: &BuildContextRef,
    tbl_info: &TableInfo,
    expr: &str,
    part_cols: &[CIStr],
    defs: &[PartitionDefinition],
    columns: &[Arc<Column>],
    names: &[Arc<FieldName>],
) -> Result<PartitionExpr, Error> {
    let (part_expr, expr_cols, offset) =
        extract_partition_expr_columns(ctx, expr, part_cols, columns, names)?;
    let mut list_prune = ForListPruning::default();
    if part_cols.is_empty() {
        list_prune.build_list_pruner(ctx, expr, defs, expr_cols, columns, names)?;
    } else {
        list_prune.build_list_columns_pruner(ctx, tbl_info, part_cols, defs, columns, names)?;
    }
    Ok(PartitionExpr {
        upper_bounds: Vec::new(),
        orig_expr: None,
        expr: part_expr,
        for_key_pruning: None,
        for_range_pruning: None,
        for_range_columns_pruning: None,
        column_offset: offset,
        for_list_pruning: Some(list_prune),
    })
}

// go: generateHashPartitionExpr L1
fn generate_hash_partition_expr(
    ctx: &BuildContextRef,
    expr_str: &str,
    columns: &[Arc<Column>],
    names: &[Arc<FieldName>],
) -> Result<PartitionExpr, Error> {
    let schema = new_schema(columns.to_vec());
    let orig_expr = parse_expr(expr_str)?;
    let opts = BuildOptions::with_input_schema_and_names(Some(&schema), Some(names), None);
    let exprs = match build_simple_expr(ctx, &orig_expr, &opts) {
        Ok(e) => e,
        Err(err) => {
            log_error!(
                "wrong table partition expression",
                "expression" => expr_str,
                "error" => &err
            );
            return Err(err);
        }
    };
    let partition_cols = extract_columns(&exprs);
    let mut offset = vec![0usize; partition_cols.len()];
    for (i, col) in columns.iter().enumerate() {
        for (j, partition_col) in partition_cols.iter().enumerate() {
            if partition_col.unique_id == col.unique_id {
                offset[j] = i;
            }
        }
    }
    let _ = exprs.hash_code();
    Ok(PartitionExpr {
        upper_bounds: Vec::new(),
        orig_expr: Some(Arc::new(orig_expr)),
        expr: Some(exprs),
        for_key_pruning: None,
        for_range_pruning: None,
        for_range_columns_pruning: None,
        column_offset: offset,
        for_list_pruning: None,
    })
}

impl PartitionedTableImpl {
    /// Returns whether `partition_expr` was already populated (e.g. eagerly during
    /// `new_partitioned_table` when `BuildSimpleExpr` is registered).
    // glue: A3 (diagnostic check that PartitionExpr was eagerly populated)
    pub fn has_partition_expr_eagerly_built(&self) -> bool {
        matches!(self.partition_expr.get(), Some(Ok(Some(_))))
    }

    /// Recomputes the heap-size estimate from live fields (equals cached `mem_size()` whenever
    /// `partition_expr` was built eagerly at construction).
    // glue: A3 (isolated mem_size recomputation for verification and timing)
    pub fn recompute_mem_size(&self) -> u64 {
        compute_partitioned_table_mem_size(
            &self.common,
            &self.partitions,
            &self.eval_buffer_types,
            self.eval_buffer_types.capacity(),
            &self.double_write_partitions,
            self.partition_expr.get(),
        )
    }

    // glue: lazy OnceLock initializer for PartitionExpr (supports rank-9 infoschema unit tests without planner hooks and defers blocked-by:* errors out of InfoSchema reload)
    fn ensure_partition_expr(&self) -> Result<Option<Arc<PartitionExpr>>, Error> {
        if let Some(res) = self.partition_expr.get() {
            return res.clone();
        }
        let tbl_info = self.common.meta();
        let Some(pi) = tbl_info.get_partition_info() else {
            return Ok(None);
        };
        let built = new_partition_expr(
            tbl_info,
            pi.type_,
            &pi.expr,
            pi.columns.as_deref().unwrap_or(&[]),
            pi.definitions.as_deref().unwrap_or(&[]),
        )
        .map(|opt| opt.map(Arc::new));
        match &built {
            Ok(_) => {
                let _ = self.partition_expr.set(built.clone());
            }
            Err(err) if tidb_base::blocked::blocked_by(err).is_some() => {
                let _ = self.partition_expr.set(Err(err.clone()));
            }
            Err(_) => {}
        }
        built
    }

    // go: partitionedTable.getPartition L1
    pub fn get_partition_concrete(&self, pid: i64) -> Option<Arc<Partition>> {
        self.partitions.get(&pid).map(Arc::clone)
    }

    // go: partitionedTable.locatePartitionCommon L1
    fn locate_partition_common(
        &self,
        ctx: &dyn EvalContext,
        tp: PartitionType,
        partition_expr: &PartitionExpr,
        num: u64,
        columns_partitioned: bool,
        r: &[Datum],
    ) -> Result<isize, Error> {
        let idx = match tp {
            PartitionTypeRange => {
                let idx = if columns_partitioned {
                    self.locate_range_column_partition(ctx, partition_expr, r)?
                } else {
                    self.locate_range_partition(ctx, partition_expr, r)?
                };
                if let Some(pi) = self.common.meta().get_partition_info()
                    && pi.can_have_overlapping_dropping_partition()
                    && pi.is_dropping(idx)
                {
                    let def_name = pi
                        .definitions
                        .as_deref()
                        .and_then(|d| d.get(idx as usize))
                        .map(|d| d.name.o.as_str())
                        .unwrap_or("");
                    return Err(ErrNoPartitionForGivenValue.gen_with_stack_by_args(go_args![
                        format!("matching a partition being dropped, '{def_name}'")
                    ]));
                }
                idx
            }
            PartitionTypeHash => self.locate_hash_partition(ctx, partition_expr, num, r)?,
            PartitionTypeKey => partition_expr
                .for_key_pruning
                .as_ref()
                .expect("KEY partition must have ForKeyPruning")
                .locate_key_partition(num, r)?,
            PartitionTypeList => {
                let idx = partition_expr.locate_list_partition(ctx, r)?;
                if let Some(pi) = self.common.meta().get_partition_info()
                    && idx != pi.get_overlapping_dropping_partition_idx(idx)
                {
                    let def_name = pi
                        .definitions
                        .as_deref()
                        .and_then(|d| d.get(idx as usize))
                        .map(|d| d.name.o.as_str())
                        .unwrap_or("");
                    return Err(ErrNoPartitionForGivenValue.gen_with_stack_by_args(go_args![
                        format!("matching a partition being dropped, '{def_name}'")
                    ]));
                }
                idx
            }
            PartitionTypeNone => 0,
            _ => return Err(ErrUnknownPartition.clone()),
        };
        Ok(idx)
    }

    // go: partitionedTable.locatePartitionIdx L1
    fn locate_partition_idx(&self, ctx: &dyn EvalContext, r: &[Datum]) -> Result<isize, Error> {
        let pi = self
            .common
            .meta()
            .get_partition_info()
            .ok_or_else(|| ErrUnknownPartition.clone())?;
        let pe = self
            .ensure_partition_expr()?
            .ok_or_else(|| ErrUnknownPartition.clone())?;
        let columns_set = !pi.columns.as_deref().unwrap_or(&[]).is_empty();
        self.locate_partition_common(ctx, pi.type_, &pe, pi.num, columns_set, r)
    }

    // go: partitionedTable.locatePartition L1
    fn locate_partition(&self, ctx: &dyn EvalContext, r: &[Datum]) -> Result<i64, Error> {
        let idx = self.locate_partition_idx(ctx, r)?;
        let pi = self
            .common
            .meta()
            .get_partition_info()
            .ok_or_else(|| ErrUnknownPartition.clone())?;
        Ok(pi.definitions.as_deref().unwrap_or(&[])[idx as usize].id)
    }

    // go: partitionedTable.locateRangeColumnPartition L2 (local MutRow instead of sync.Pool per M-POOL)
    fn locate_range_column_partition(
        &self,
        ctx: &dyn EvalContext,
        partition_expr: &PartitionExpr,
        r: &[Datum],
    ) -> Result<isize, Error> {
        let upper_bounds = &partition_expr.upper_bounds;
        let mut last_error: Option<Error> = None;
        let mut eval_buffer = init_eval_buffer(&self.eval_buffer_types);
        let st = EvalState::new();
        let idx = upper_bounds.partition_point(|bound| {
            if last_error.is_some() {
                return false;
            }
            eval_buffer.set_datums(r);
            match bound.eval_int(ctx, &st, eval_buffer.to_row()) {
                Err(err) => {
                    last_error = Some(err);
                    false
                }
                Ok(None) => {
                    // NULL always goes to the lowest partition.
                    false
                }
                Ok(Some(ret)) => ret <= 0,
            }
        });
        if let Some(err) = last_error {
            return Err(err);
        }
        if idx >= upper_bounds.len() {
            return Err(
                ErrNoPartitionForGivenValue.gen_with_stack_by_args(go_args!["from column_list"])
            );
        }
        Ok(idx as isize)
    }

    // go: partitionedTable.locateRangePartition L2 (local MutRow instead of sync.Pool per M-POOL)
    fn locate_range_partition(
        &self,
        ctx: &dyn EvalContext,
        partition_expr: &PartitionExpr,
        r: &[Datum],
    ) -> Result<isize, Error> {
        let expr = partition_expr
            .expr
            .as_ref()
            .expect("RANGE partition must have Expr");
        let (ret, is_null) = if let Some(col) = expr.as_column() {
            let d = &r[col.index as usize];
            (d.get_int64(), d.is_null())
        } else {
            let mut eval_buffer = init_eval_buffer(&self.eval_buffer_types);
            eval_buffer.set_datums(r);
            match expr.eval_int(ctx, &EvalState::new(), eval_buffer.to_row())? {
                Some(v) => (v, false),
                None => (0, true),
            }
        };
        let unsigned = has_unsigned_flag(expr.get_type(ctx).get_flag());
        let ranges = partition_expr
            .for_range_pruning
            .as_ref()
            .expect("RANGE partition must have ForRangePruning");
        let length = ranges.less_than.len();
        let pos = if is_null {
            0
        } else {
            (0..length)
                .collect::<Vec<_>>()
                .partition_point(|&i| ranges.compare(i, ret, unsigned) <= 0)
        };
        if pos >= length {
            let value_msg = if unsigned {
                format!("{}", ret as u64)
            } else {
                format!("{ret}")
            };
            return Err(ErrNoPartitionForGivenValue.gen_with_stack_by_args(go_args![value_msg]));
        }
        Ok(pos as isize)
    }

    // go: partitionedTable.locateHashPartition L2 (local MutRow instead of sync.Pool per M-POOL)
    fn locate_hash_partition(
        &self,
        ctx: &dyn EvalContext,
        part_expr: &PartitionExpr,
        num_parts: u64,
        r: &[Datum],
    ) -> Result<isize, Error> {
        let expr = part_expr
            .expr
            .as_ref()
            .expect("HASH partition must have Expr");
        let ret = if let Some(col) = expr.as_column() {
            let d = &r[col.index as usize];
            let data = match d.kind() {
                tidb_types::datum::KindInt64 | tidb_types::datum::KindUint64 => d.clone(),
                _ => {
                    let mut d_owned = d.clone();
                    let (converted, err) =
                        d_owned.convert_to(&ctx.type_ctx(), &new_field_type(TypeLong));
                    err?;
                    converted
                }
            };
            data.get_int64()
        } else {
            let mut eval_buffer = init_eval_buffer(&self.eval_buffer_types);
            eval_buffer.set_datums(r);
            match expr.eval_int(ctx, &EvalState::new(), eval_buffer.to_row())? {
                Some(v) => v,
                None => return Ok(0),
            }
        };
        let mut rem = ret.wrapping_rem(num_parts as i64);
        if rem < 0 {
            rem = rem.wrapping_neg();
        }
        Ok(rem as isize)
    }
}

impl Table for PartitionedTableImpl {
    // glue: embedded TableCommon.Cols
    fn cols(&self) -> &[ColumnRef] {
        self.common.cols()
    }
    // glue: embedded TableCommon.VisibleCols
    fn visible_cols(&self) -> &[ColumnRef] {
        self.common.visible_cols()
    }
    // glue: embedded TableCommon.HiddenCols
    fn hidden_cols(&self) -> &[ColumnRef] {
        self.common.hidden_cols()
    }
    // glue: embedded TableCommon.WritableCols
    fn writable_cols(&self) -> &[ColumnRef] {
        self.common.writable_cols()
    }
    // glue: embedded TableCommon.DeletableCols
    fn deletable_cols(&self) -> &[ColumnRef] {
        self.common.deletable_cols()
    }
    // glue: embedded TableCommon.FullHiddenColsAndVisibleCols
    fn full_hidden_cols_and_visible_cols(&self) -> &[ColumnRef] {
        self.common.full_hidden_cols_and_visible_cols()
    }
    // glue: embedded TableCommon.Indices
    fn indices(&self) -> &[IndexRef] {
        self.common.indices()
    }
    // glue: embedded TableCommon.DeletableIndices
    fn deletable_indices(&self) -> &[IndexRef] {
        self.common.deletable_indices()
    }
    // glue: embedded TableCommon.RecordPrefix
    fn record_prefix(&self) -> &Key {
        self.common.record_prefix()
    }
    // glue: embedded TableCommon.IndexPrefix
    fn index_prefix(&self) -> &Key {
        self.common.index_prefix()
    }
    // glue: embedded TableCommon.Allocators
    fn allocators(&self) -> Allocators {
        self.common.allocators()
    }
    // glue: embedded TableCommon.Meta
    fn meta(&self) -> &Arc<TableInfo> {
        self.common.meta()
    }
    // glue: embedded TableCommon.Type
    fn type_(&self) -> Type {
        self.common.type_()
    }
    // go: partitionedTable.GetPartitionedTable L1
    fn get_partitioned_table(&self) -> Option<&dyn PartitionedTable> {
        Some(self)
    }
    // glue: type assertion t.(table.PhysicalTable) (M-IFACE)
    fn as_physical_table(&self) -> Option<&dyn PhysicalTable> {
        Some(self)
    }
    // glue: a partitioned table is not a CachedTable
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

impl PhysicalTable for PartitionedTableImpl {
    // glue: embedded TableCommon.GetPhysicalID
    fn get_physical_id(&self) -> i64 {
        self.common.get_physical_id()
    }
}

impl PartitionedTable for PartitionedTableImpl {
    // go: partitionedTable.GetPartition L1
    fn get_partition(&self, pid: i64) -> Option<Arc<dyn PhysicalTable>> {
        self.get_partition_concrete(pid)
            .map(|p| p as Arc<dyn PhysicalTable>)
    }

    // go: partitionedTable.GetPartitionByRow L1
    fn get_partition_by_row(
        &self,
        ctx: &dyn EvalContext,
        r: &[Datum],
    ) -> Result<Arc<dyn PhysicalTable>, Error> {
        let pid = self.locate_partition(ctx, r)?;
        self.get_partition(pid)
            .ok_or_else(|| ErrUnknownPartition.clone())
    }

    // go: partitionedTable.GetPartitionIdxByRow L1
    fn get_partition_idx_by_row(&self, ctx: &dyn EvalContext, r: &[Datum]) -> Result<isize, Error> {
        self.locate_partition_idx(ctx, r)
    }

    // go: partitionedTable.GetAllPartitionIDs L1
    fn get_all_partition_ids(&self) -> Vec<i64> {
        let mut pt_ids = Vec::with_capacity(self.partitions.len());
        for &id in self.partitions.keys() {
            if self.double_write_partitions.contains(&id) {
                continue;
            }
            pt_ids.push(id);
        }
        pt_ids
    }

    // go: partitionedTable.GetPartitionColumnIDs L1
    fn get_partition_column_ids(&self) -> Vec<i64> {
        let Some(pi) = self.common.meta().get_partition_info() else {
            return Vec::new();
        };
        let pi_cols = pi.columns.as_deref().unwrap_or(&[]);
        if !pi_cols.is_empty() {
            let mut col_ids = Vec::with_capacity(pi_cols.len());
            for name in pi_cols {
                if let Some(col) = find_col_lower_case(self.cols(), &name.l) {
                    col_ids.push(col.id);
                }
            }
            return col_ids;
        }
        let Ok(Some(pe)) = self.ensure_partition_expr() else {
            return Vec::new();
        };
        let Some(expr) = &pe.expr else {
            return Vec::new();
        };
        extract_columns(expr).into_iter().map(|c| c.id).collect()
    }

    // go: partitionedTable.GetPartitionColumnNames L1
    fn get_partition_column_names(&self) -> Vec<CIStr> {
        let Some(pi) = self.common.meta().get_partition_info() else {
            return Vec::new();
        };
        let pi_cols = pi.columns.as_deref().unwrap_or(&[]);
        if !pi_cols.is_empty() {
            return pi_cols.to_vec();
        }
        let col_ids = self.get_partition_column_ids();
        let mut col_names = Vec::with_capacity(col_ids.len());
        for col_id in col_ids {
            for col in self.cols() {
                if col.id == col_id {
                    col_names.push(col.name.clone());
                }
            }
        }
        col_names
    }

    // go: partitionedTable.PartitionExpr L1
    fn partition_expr(&self) -> Result<Option<Arc<PartitionExpr>>, Error> {
        self.ensure_partition_expr()
    }
}

/// NewPartitionTableWithGivenSets creates a new partitioned table restricted to `partitions`.
// go: NewPartitionTableWithGivenSets L1
pub fn new_partition_table_with_given_sets(tbl: TableRef, partitions: HashSet<i64>) -> TableRef {
    if tbl.as_any().is::<PartitionedTableImpl>() {
        return Arc::new(PartitionTableWithGivenSets {
            inner: tbl,
            given_set_partitions: partitions,
        });
    }
    tbl
}

impl PartitionTableWithGivenSets {
    // glue: downcast helper for embedded PartitionedTableImpl
    fn inner_pt(&self) -> &PartitionedTableImpl {
        self.inner
            .as_any()
            .downcast_ref::<PartitionedTableImpl>()
            .expect("PartitionTableWithGivenSets wraps PartitionedTableImpl")
    }
}

impl Table for PartitionTableWithGivenSets {
    // glue: forwards embedded table.PartitionedTable method
    fn cols(&self) -> &[ColumnRef] {
        self.inner.cols()
    }
    // glue: forwards embedded table.PartitionedTable method
    fn visible_cols(&self) -> &[ColumnRef] {
        self.inner.visible_cols()
    }
    // glue: forwards embedded table.PartitionedTable method
    fn hidden_cols(&self) -> &[ColumnRef] {
        self.inner.hidden_cols()
    }
    // glue: forwards embedded table.PartitionedTable method
    fn writable_cols(&self) -> &[ColumnRef] {
        self.inner.writable_cols()
    }
    // glue: forwards embedded table.PartitionedTable method
    fn deletable_cols(&self) -> &[ColumnRef] {
        self.inner.deletable_cols()
    }
    // glue: forwards embedded table.PartitionedTable method
    fn full_hidden_cols_and_visible_cols(&self) -> &[ColumnRef] {
        self.inner.full_hidden_cols_and_visible_cols()
    }
    // glue: forwards embedded table.PartitionedTable method
    fn indices(&self) -> &[IndexRef] {
        self.inner.indices()
    }
    // glue: forwards embedded table.PartitionedTable method
    fn deletable_indices(&self) -> &[IndexRef] {
        self.inner.deletable_indices()
    }
    // glue: forwards embedded table.PartitionedTable method
    fn record_prefix(&self) -> &Key {
        self.inner.record_prefix()
    }
    // glue: forwards embedded table.PartitionedTable method
    fn index_prefix(&self) -> &Key {
        self.inner.index_prefix()
    }
    // glue: forwards embedded table.PartitionedTable method
    fn allocators(&self) -> Allocators {
        self.inner.allocators()
    }
    // glue: forwards embedded table.PartitionedTable method
    fn meta(&self) -> &Arc<TableInfo> {
        self.inner.meta()
    }
    // glue: forwards embedded table.PartitionedTable method
    fn type_(&self) -> Type {
        self.inner.type_()
    }
    // glue: forwards embedded table.PartitionedTable method
    fn get_partitioned_table(&self) -> Option<&dyn PartitionedTable> {
        Some(self)
    }
    // glue: forwards embedded table.PartitionedTable method
    fn as_physical_table(&self) -> Option<&dyn PhysicalTable> {
        Some(self)
    }
    // glue: forwards embedded table.PartitionedTable method
    fn as_cached_table(&self) -> Option<&dyn CachedTable> {
        None
    }
    // glue: forwards embedded table.PartitionedTable method
    fn mem_size(&self) -> u64 {
        self.inner.mem_size()
    }
    // glue: Rust Any downcast support
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl PhysicalTable for PartitionTableWithGivenSets {
    // glue: forwards embedded table.PartitionedTable method
    fn get_physical_id(&self) -> i64 {
        self.inner_pt().get_physical_id()
    }
}

impl PartitionedTable for PartitionTableWithGivenSets {
    // glue: forwards embedded table.PartitionedTable method
    fn get_partition(&self, pid: i64) -> Option<Arc<dyn PhysicalTable>> {
        self.inner_pt().get_partition(pid)
    }

    // go: partitionTableWithGivenSets.GetPartitionByRow L1
    fn get_partition_by_row(
        &self,
        ctx: &dyn EvalContext,
        r: &[Datum],
    ) -> Result<Arc<dyn PhysicalTable>, Error> {
        let pid = self.inner_pt().locate_partition(ctx, r)?;
        if !self.given_set_partitions.contains(&pid) {
            return Err(ErrRowDoesNotMatchGivenPartitionSet.clone());
        }
        self.inner_pt()
            .get_partition(pid)
            .ok_or_else(|| ErrUnknownPartition.clone())
    }

    // glue: forwards embedded table.PartitionedTable method
    fn get_partition_idx_by_row(&self, ctx: &dyn EvalContext, r: &[Datum]) -> Result<isize, Error> {
        self.inner_pt().get_partition_idx_by_row(ctx, r)
    }

    // go: partitionTableWithGivenSets.GetAllPartitionIDs L1
    fn get_all_partition_ids(&self) -> Vec<i64> {
        self.given_set_partitions.iter().copied().collect()
    }

    // glue: forwards embedded table.PartitionedTable method
    fn get_partition_column_ids(&self) -> Vec<i64> {
        self.inner_pt().get_partition_column_ids()
    }

    // glue: forwards embedded table.PartitionedTable method
    fn get_partition_column_names(&self) -> Vec<CIStr> {
        self.inner_pt().get_partition_column_names()
    }

    // glue: forwards embedded table.PartitionedTable method
    fn partition_expr(&self) -> Result<Option<Arc<PartitionExpr>>, Error> {
        self.inner_pt().partition_expr()
    }
}

/// FindPartitionByName finds partition in table meta by name.
// go: FindPartitionByName L1
pub fn find_partition_by_name(meta: &TableInfo, par_name: &str) -> Result<i64, Error> {
    let lower = par_name.to_ascii_lowercase();
    if let Some(pi) = meta.get_partition_info() {
        for def in pi.definitions.as_deref().unwrap_or(&[]) {
            if def.name.l.eq_ignore_ascii_case(&lower) {
                return Ok(def.id);
            }
        }
    }
    Err(ErrUnknownPartition.gen_with_stack_by_args(go_args![lower, meta.name.o.clone()]))
}

// go: parseExpr L2 (Rust parser error text wrapped in ErrParse)
pub fn parse_expr(expr_str: &str) -> Result<ast::Expr, Error> {
    let sql = format!("select {expr_str}");
    match parse(&sql, &ParseOptions::default()) {
        Ok(mut out) => {
            if let Some(ast::Stmt::Select(sel)) = out.stmts.get_mut(0)
                && let Some(field) = sel.fields.fields.get_mut(0)
                && let Some(e) = field.expr.take()
            {
                return Ok(e);
            }
            Err(ClassParser
                .new_std(errno::ErrParse)
                .gen_with_stack_by_args(go_args![
                    "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use",
                    "not an expression"
                ]))
        }
        Err(e) => Err(ClassParser
            .new_std(errno::ErrParse)
            .gen_with_stack_by_args(go_args![
                "You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use",
                e.to_string()
            ])),
    }
}

// go: compareUnsigned L1
pub fn compare_unsigned(v1: i64, v2: i64) -> i32 {
    match (v1 as u64).cmp(&(v2 as u64)) {
        std::cmp::Ordering::Greater => 1,
        std::cmp::Ordering::Equal => 0,
        std::cmp::Ordering::Less => -1,
    }
}
