//! go-file: pkg/util/rowDecoder/decoder.go
//!
//! `RowDecoder` decodes a row value into datums and evaluates the virtual generated columns
//! (`pkg/util/rowDecoder`, a D00.3 leaf utility file, ported whole on first need by the
//! TABLESAMPLE region sampler: constitution §4.4).
//!
//! Carriers:
//! - Go's `map[int64]Column` (`decodeColMap`) is a `HashMap`; the loops Go runs over it in map
//!   order run in the order of the columns' offsets (M-MAPORDER: the result does not depend
//!   on the order, only which of two failing columns reports its error first).
//! - The column field types the row codec decodes with are the table columns' (`Borrow`
//!   through [`ColFieldType`], N13: no copy).

use std::borrow::Borrow;
use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::time::Location;
use tidb_chunk::mutrow::{MutRow, mut_row_from_types};
use tidb_chunk::row::Row;
use tidb_expression::ExprRef;
use tidb_expression::expression::EvalState;
use tidb_kv::key::Handle;
use tidb_model::ExtraHandleID;
use tidb_parser::types::FieldType;
use tidb_sessionctx::exprctx::BuildContext;
use tidb_tablecodec::rowcodec::common::is_new_format;
use tidb_tablecodec::tablecodec;
use tidb_types::datum::Datum;

use crate::table::TableRef;
use crate::table::column::{ColumnRef, cast_column_value};
use crate::tables::{get_changing_col_val, get_col_default_value, try_get_common_pk_column_ids};

/// Column contains the info and generated expr of column.
#[derive(Clone)]
pub struct Column {
    pub col: ColumnRef,
    pub gen_expr: Option<ExprRef>,
}

/// The field type of a table column, borrowed by the row codec (Go's `&col.Col.ColumnInfo.FieldType`).
// glue: Borrow<FieldType> over a shared table column (N13)
#[derive(Clone)]
pub struct ColFieldType(ColumnRef);

impl Borrow<FieldType> for ColFieldType {
    // glue: Borrow<FieldType> over a shared table column (N13)
    fn borrow(&self) -> &FieldType {
        &self.0.field_type
    }
}

/// RowDecoder decodes a byte slice into datums and eval the generated column value.
///
/// Go's `tbl` field is read only by `NewRowDecoder` (its meta), so it is not kept.
pub struct RowDecoder {
    mut_row: MutRow,
    /// `colMap`, in the order of the columns' offsets (see the module doc).
    col_map: Vec<(i64, Column)>,
    col_types: HashMap<i64, ColFieldType>,
    default_vals: Vec<Datum>,
    cols: Vec<Option<ColumnRef>>,
    pk_cols: Vec<i64>,
}

/// NewRowDecoder returns a new RowDecoder.
// go: NewRowDecoder L1 [M-MAPORDER]
pub fn new_row_decoder(
    tbl: &TableRef,
    cols: &[ColumnRef],
    decode_col_map: HashMap<i64, Column>,
) -> RowDecoder {
    let tbl_info = tbl.meta();
    let mut col_field_map = HashMap::with_capacity(decode_col_map.len());
    for (&id, col) in &decode_col_map {
        col_field_map.insert(id, ColFieldType(Arc::clone(&col.col)));
    }

    let mut tps: Vec<Option<FieldType>> = vec![None; cols.len()];
    for col in cols {
        // Even for changing column in column type change, we target field type uniformly.
        tps[col.offset as usize] = Some(col.field_type.clone());
    }
    let tps: Vec<FieldType> = tps
        .into_iter()
        .map(|t| t.expect("invalid memory address or nil pointer dereference"))
        .collect();
    let pk_cols = if tbl_info.is_common_handle {
        try_get_common_pk_column_ids(tbl_info).unwrap_or_default()
    } else if tbl_info.pk_is_handle {
        vec![
            tbl_info
                .get_pk_col_info()
                .expect("invalid memory address or nil pointer dereference")
                .id,
        ]
    } else {
        // support decoding _tidb_rowid.
        vec![ExtraHandleID as i64]
    };
    let mut col_map: Vec<(i64, Column)> = decode_col_map.into_iter().collect();
    col_map.sort_by_key(|(_, c)| c.col.offset);
    RowDecoder {
        mut_row: mut_row_from_types(&tps),
        col_map,
        col_types: col_field_map,
        default_vals: vec![Datum::default(); cols.len()],
        cols: cols.iter().map(|c| Some(Arc::clone(c))).collect(),
        pk_cols,
    }
}

impl RowDecoder {
    /// DecodeAndEvalRowWithMap decodes a byte slice into datums and evaluates the generated
    /// column value.
    // go: RowDecoder.DecodeAndEvalRowWithMap L1 [M-MAPORDER, M-ERRVAL]
    pub fn decode_and_eval_row_with_map(
        &mut self,
        ctx: &dyn BuildContext,
        handle: &Handle,
        b: &[u8],
        decode_loc: &Arc<Location>,
        row: HashMap<i64, Datum>,
    ) -> Result<HashMap<i64, Datum>, Error> {
        let row = if is_new_format(b) {
            tablecodec::decode_row_with_map_new(b, &self.col_types, Some(decode_loc), Some(row))?
        } else {
            tablecodec::decode_row_with_map(b, &self.col_types, Some(decode_loc), Some(row))?
        };
        let (row, err) = tablecodec::decode_handle_to_datum_map(
            Some(handle),
            &self.pk_cols,
            &self.col_types,
            Some(decode_loc),
            Some(row),
        );
        err?;
        for (_, d_col) in &self.col_map {
            let col_info = &d_col.col;
            if let Some(val) = row.get(&col_info.id) {
                self.mut_row
                    .set_value(col_info.offset as usize, &val.get_value());
                continue;
            }
            if d_col.gen_expr.is_some() {
                // Go reads the missing map entry: the zero Datum.
                self.mut_row
                    .set_value(col_info.offset as usize, &Datum::default().get_value());
                continue;
            }
            let val = if d_col.col.change_state_info.is_some() {
                get_changing_col_val(ctx, &self.cols, &d_col.col, &row, &mut self.default_vals)?.0
            } else {
                // Get the default value of the column in the generated column expression.
                get_col_default_value(ctx, &d_col.col, &mut self.default_vals)?
            };
            self.mut_row
                .set_value(col_info.offset as usize, &val.get_value());
        }
        self.eval_remained_expr_column_map(ctx, row)
    }

    /// CurrentRowWithDefaultVal returns current decoding row with default column values set
    /// properly. Please make sure calling DecodeAndEvalRowWithMap first.
    // go: RowDecoder.CurrentRowWithDefaultVal L1
    pub fn current_row_with_default_val(&self) -> Row<'_> {
        self.mut_row.to_row()
    }

    /// DecodeTheExistedColumnMap is used by ddl column-type-change first column reorg stage.
    /// In the function, we only decode the existed column in the row and fill the default
    /// value. For changing column, we shouldn't cast it here, because we will do a unified
    /// cast operation latter. For generated column, we didn't cast it here too, because the
    /// eval process will depend on the changing column.
    // go: RowDecoder.DecodeTheExistedColumnMap L1 [M-MAPORDER, M-ERRVAL]
    pub fn decode_the_existed_column_map(
        &mut self,
        ctx: &dyn BuildContext,
        handle: &Handle,
        b: &[u8],
        decode_loc: &Arc<Location>,
        row: HashMap<i64, Datum>,
    ) -> Result<HashMap<i64, Datum>, Error> {
        let row = if is_new_format(b) {
            tablecodec::decode_row_with_map_new(b, &self.col_types, Some(decode_loc), Some(row))?
        } else {
            tablecodec::decode_row_with_map(b, &self.col_types, Some(decode_loc), Some(row))?
        };
        let (mut row, err) = tablecodec::decode_handle_to_datum_map(
            Some(handle),
            &self.pk_cols,
            &self.col_types,
            Some(decode_loc),
            Some(row),
        );
        err?;
        for (_, d_col) in &self.col_map {
            let col_info = &d_col.col;
            if let Some(val) = row.get(&col_info.id) {
                self.mut_row
                    .set_value(col_info.offset as usize, &val.get_value());
                continue;
            }
            if d_col.gen_expr.is_some() || d_col.col.change_state_info.is_some() {
                // Go reads the missing map entry: the zero Datum.
                self.mut_row
                    .set_value(col_info.offset as usize, &Datum::default().get_value());
                continue;
            }
            // Get the default value of the column in the generated column expression.
            let val = get_col_default_value(ctx, &d_col.col, &mut self.default_vals)?;
            // Fill the default value into map.
            self.mut_row
                .set_value(col_info.offset as usize, &val.get_value());
            row.insert(col_info.id, val);
        }
        // return the existed column map here.
        Ok(row)
    }

    /// EvalRemainedExprColumnMap is used by ddl column-type-change first column reorg stage.
    /// It is always called after DecodeTheExistedColumnMap to finish the generated column
    /// evaluation.
    // go: RowDecoder.EvalRemainedExprColumnMap L1 [M-ERRVAL]
    pub fn eval_remained_expr_column_map(
        &mut self,
        ctx: &dyn BuildContext,
        mut row: HashMap<i64, Datum>,
    ) -> Result<HashMap<i64, Datum>, Error> {
        let mut keys: Vec<isize> = Vec::with_capacity(self.col_map.len());
        let mut ids: HashMap<isize, usize> = HashMap::with_capacity(self.col_map.len());
        for (i, (_, col)) in self.col_map.iter().enumerate() {
            keys.push(col.col.offset);
            ids.insert(col.col.offset, i);
        }
        keys.sort();
        let eval_ctx = ctx.get_eval_ctx();
        let st = EvalState::new();
        for id in keys {
            let (k, col) = &self.col_map[ids[&id]];
            let Some(gen_expr) = &col.gen_expr else {
                continue;
            };
            // Eval the column value
            let val = gen_expr.eval(&*eval_ctx, &st, self.mut_row.to_row())?;
            let (val, err) = cast_column_value(ctx, val, col.col.to_info(), false, true);
            err?;

            self.mut_row
                .set_value(col.col.offset as usize, &val.get_value());
            row.insert(*k, val);
        }
        // return the existed and evaluated column map here.
        Ok(row)
    }
}

/// BuildFullDecodeColMap builds a map that contains [columnID -> struct{*table.Column,
/// expression.Expression}] from all columns.
// go: BuildFullDecodeColMap L1
pub fn build_full_decode_col_map(
    cols: &[ColumnRef],
    schema: &tidb_expression::Schema,
) -> HashMap<i64, Column> {
    let mut decode_col_map = HashMap::with_capacity(cols.len());
    for col in cols {
        decode_col_map.insert(
            col.id,
            Column {
                col: Arc::clone(col),
                gen_expr: schema.columns[col.offset as usize].virtual_expr.clone(),
            },
        );
    }
    decode_col_map
}
