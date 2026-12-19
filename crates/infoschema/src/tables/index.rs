//! go-file: pkg/table/tables/index.go
//!
//! The `index` struct behind `table.Index` (block D06.4 part 1): construction and metadata.
//! Key encoding, `FetchValues` and the index helpers used by the index read paths are
//! part 2; `Create`, `Delete`, `Exist`, the temp-index and duplicate-key helpers and the
//! partial-index condition evaluation are the write path.

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::time::Location;
use tidb_base::mysql;
use tidb_kv::key::{Handle, new_partition_handle};
use tidb_model::{GlobalIndexVersionV1, IndexInfo, TableInfo, get_idx_changing_field_type};
use tidb_parser::types::FieldType;
use tidb_sessionctx::errctx;
use tidb_tablecodec::rowcodec::{ColInfo, field_type_from_model_column};
use tidb_tablecodec::tablecodec;
use tidb_types::datum::Datum;

use crate::table::column::cast_column_value_with_strict_mode;
use crate::table::{Index, IndexRef};

// go-exception: X NeedRestoredData (write path / mutation_checker only, D06.4 spec §1.2)
// go-exception: X index.GenIndexValue (write path only, D06.4 spec §1.2)
// go-exception: X index.getIndexedValue (write path only, D06.4 spec §1.2)
// go-exception: X index.MeetPartialCondition (write path only, D06.4 spec §1.2)
// go-exception: X index.MeetPartialConditionWithChunk (write path only, D06.4 spec §1.2)
// go-exception: X index.Create (write path only, D06.4 spec §1.2)
// go-exception: X index.create (write path only, D06.4 spec §1.2)
// go-exception: X index.Delete (write path only, D06.4 spec §1.2)
// go-exception: X index.mayDDLMergingTempIndex (DDL / write path only, D06.4 spec §1.2)
// go-exception: X index.GenIndexKVIter (write path only, D06.4 spec §1.2)
// go-exception: X GenTempIdxKeyByState (DDL / write path only, D06.4 spec §1.2)
// go-exception: X index.Exist (write path only, D06.4 spec §1.2)
// go-exception: X FetchDuplicatedHandle (write path only, D06.4 spec §1.2)
// go-exception: X FetchDuplicatedHandleForTempIndexKey (DDL / write path only, D06.4 spec §1.2)
// go-exception: X getKeyInTxn (write path only, D06.4 spec §1.2)
// go-exception: X index.FetchValues (write path / lightning only, D06.4 spec §1.2)
// go-exception: X fetchIndexRow (write path only, D06.4 spec §1.2)
// go-exception: X FindChangingCol (0 non-test callers in Go pkg/, D06.4 close-out)
// go-exception: X IsIndexWritable (write path / batch_checker only, D06.4 spec §1.2)
// go-exception: X GenIndexValueFromIndex (DDL / lightning duplicate check only, D06.4 close-out)
// go-exception: X ExtractColumnsFromCondition (DDL partial-index backfill only, Go ddl/index.go:3977 & ddl/copr/copr_ctx.go)
// go-exception: X DedupIndexColumns (DDL partial-index backfill only, Go ddl/index.go:3981 & ddl/copr/copr_ctx.go)
// go-exception: X extractColumnsFromExpr (helper of ExtractColumnsFromCondition, DDL only)
// go-exception: X init (Go package init wiring tableutil.TempTableFromMeta, compile-time replaced)

/// index is the data structure for index data in the KV store.
///
/// Go also keeps the parsed partial-index condition (`indexPartialCondition`, built with
/// `expression.ParseSimpleExpr`) and a pool of evaluation buffers. Both are read only by
/// `MeetPartialCondition*` on the write path, so they are not built (see [`new_index`]).
pub struct IndexImpl {
    idx_info: Arc<IndexInfo>,
    tbl_info: Arc<TableInfo>,
    phy_tbl_id: i64,
}

/// NewIndex builds a new Index object.
///
/// The partial-index condition (`ConditionExprString`) is parsed in Go only for the write
/// path (`MeetPartialCondition`); its `ParseSimpleExpr` is not called, so a condition that
/// does not parse is not reported here (D06.4 spec §4).
// go: NewIndex L2 (the partial-index condition, write path only, is not parsed)
pub fn new_index(
    physical_id: i64,
    tbl_info: &Arc<TableInfo>,
    index_info: Arc<IndexInfo>,
) -> Result<IndexRef, Error> {
    let index = IndexImpl {
        idx_info: index_info,
        tbl_info: Arc::clone(tbl_info),
        phy_tbl_id: physical_id,
    };
    Ok(Arc::new(index))
}

impl IndexImpl {
    // go: index.castIndexValuesToChangingTypes L1
    fn cast_index_values_to_changing_types(
        &self,
        indexed_values: &mut [Datum],
    ) -> Result<(), Error> {
        let idx_cols = self.idx_info.columns.as_deref().unwrap_or(&[]);
        let tbl_cols = self.tbl_info.columns.as_deref().unwrap_or(&[]);
        for (i, idx_col) in idx_cols.iter().enumerate() {
            let tbl_col = &tbl_cols[idx_col.offset as usize];
            if !idx_col.use_changing_type {
                continue;
            }
            let Some(changing_ft) = &tbl_col.changing_field_type else {
                continue;
            };
            let val = std::mem::take(&mut indexed_values[i]);
            let (casted, res) = cast_column_value_with_strict_mode(val, changing_ft);
            indexed_values[i] = casted;
            res?;
        }
        Ok(())
    }
}

impl Index for IndexImpl {
    /// Meta returns index info.
    // go: index.Meta L1
    fn meta(&self) -> &Arc<IndexInfo> {
        &self.idx_info
    }

    /// TableMeta returns table info.
    // go: index.TableMeta L1
    fn table_meta(&self) -> &Arc<TableInfo> {
        &self.tbl_info
    }

    /// GenIndexKey generates storage key for index values. Returned distinct indicates whether
    /// the indexed values should be distinct in storage (i.e. whether handle is encoded in the
    /// key).
    // go: index.GenIndexKey L1
    fn gen_index_key(
        &self,
        ec: &errctx::Context,
        loc: &Arc<Location>,
        indexed_values: &mut [Datum],
        h: Option<&Handle>,
        buf: Option<Vec<u8>>,
    ) -> Result<(Vec<u8>, bool), Error> {
        let mut idx_tbl_id = self.phy_tbl_id;
        let mut owned_handle: Option<Handle> = None;
        if self.idx_info.global {
            idx_tbl_id = self.tbl_info.id;
            if let Some(pi) = self.tbl_info.get_partition_info()
                && pi.new_table_id != 0
                && pi
                    .ddl_changed_index
                    .as_ref()
                    .and_then(|m| m.get(&self.idx_info.id))
                    .copied()
                    .unwrap_or(false)
            {
                idx_tbl_id = pi.new_table_id;
            }
            if let Some(handle) = h
                && !matches!(handle, Handle::Partition(_))
                && self.idx_info.global_index_version >= GlobalIndexVersionV1
            {
                owned_handle = Some(Handle::Partition(new_partition_handle(
                    self.phy_tbl_id,
                    handle.clone(),
                )));
            }
        }
        let full_handle = owned_handle.as_ref().or(h);

        self.cast_index_values_to_changing_types(indexed_values)?;

        match tablecodec::gen_index_key(
            loc,
            &self.tbl_info,
            &self.idx_info,
            idx_tbl_id,
            indexed_values,
            full_handle,
            buf,
        ) {
            Ok((key, distinct)) => Ok((key, distinct)),
            Err(err) => match ec.handle_error(err) {
                Ok(()) => Ok((Vec::new(), false)),
                Err(e) => Err(e),
            },
        }
    }
}

/// BuildRowcodecColInfoForIndexColumns builds `[]rowcodec.ColInfo` for the given index.
/// The result can be used for decoding index key-values.
// go: BuildRowcodecColInfoForIndexColumns L1
pub fn build_rowcodec_col_info_for_index_columns(
    idx_info: &IndexInfo,
    tbl_info: &TableInfo,
) -> Vec<ColInfo> {
    let idx_cols = idx_info.columns.as_deref().unwrap_or(&[]);
    let tbl_cols = tbl_info.columns.as_deref().unwrap_or(&[]);
    let mut col_info = Vec::with_capacity(idx_cols.len());
    for idx_col in idx_cols {
        let col = &tbl_cols[idx_col.offset as usize];
        let ft = get_idx_changing_field_type(idx_col, col).clone();
        col_info.push(ColInfo {
            id: col.id,
            is_pk_handle: tbl_info.pk_is_handle && mysql::has_pri_key_flag(ft.get_flag()),
            virtual_gen_col: false,
            ft: Arc::new(ft),
        });
    }
    col_info
}

/// BuildFieldTypesForIndexColumns builds the index columns field types.
// go: BuildFieldTypesForIndexColumns L1
pub fn build_field_types_for_index_columns(
    idx_info: &IndexInfo,
    tbl_info: &TableInfo,
) -> Vec<FieldType> {
    let idx_cols = idx_info.columns.as_deref().unwrap_or(&[]);
    let tbl_cols = tbl_info.columns.as_deref().unwrap_or(&[]);
    let mut tps = Vec::with_capacity(idx_cols.len());
    for idx_col in idx_cols {
        let col = &tbl_cols[idx_col.offset as usize];
        tps.push(field_type_from_model_column(col));
    }
    tps
}

/// TryAppendCommonHandleRowcodecColInfos appends the primary key columns' `rowcodec.ColInfo`
/// to `col_info` when `tbl_info` uses a version >= 1 common handle.
// go: TryAppendCommonHandleRowcodecColInfos L1
pub fn try_append_common_handle_rowcodec_col_infos(
    mut col_info: Vec<ColInfo>,
    tbl_info: &TableInfo,
) -> Vec<ColInfo> {
    if !tbl_info.is_common_handle || tbl_info.common_handle_version == 0 {
        return col_info;
    }
    if let Some(pk_idx) = crate::tables::find_primary_index(tbl_info) {
        let pk_cols = pk_idx.columns.as_deref().unwrap_or(&[]);
        let tbl_cols = tbl_info.columns.as_deref().unwrap_or(&[]);
        for idx_col in pk_cols {
            let col = &tbl_cols[idx_col.offset as usize];
            col_info.push(ColInfo {
                id: col.id,
                is_pk_handle: false,
                virtual_gen_col: false,
                ft: Arc::new(col.field_type.clone()),
            });
        }
    }
    col_info
}
