//! go-file: pkg/executor/mem_reader.go
//!
//! In-memory KV readers for `UnionScanExec` over a cached table's [`ImmutableKvCache`]
//! (D06.4 part 2 C3 / D12.1): `MemTableReader`, `MemIndexReader`, and `MemIndexLookUpReader`.
//!
//! On this read-only server the transaction write buffer (`txn.GetMemBuffer()`) is always empty
//! and local temporary tables are not created, so `CacheRangeIter` reads directly from the
//! cached table's sorted [`ImmutableKvCache`] with zero per-key heap allocations.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::time::Location;
use tidb_base::mysql;
use tidb_chunk::chunk::{self, Chunk};
use tidb_chunk::mutrow::{MutRow, mut_row_from_types};
use tidb_codec::codec::NilFlag;
use tidb_codec::number::decode_int;
use tidb_codec::{encode_key, encode_value};
use tidb_expression::expression::{eval_bool, eval_bool_with_type_ctx};
use tidb_expression::{EvalContext, EvalState, ExprRef, Schema};
use tidb_infoschema::table::column::get_col_origin_default_value_without_strict_sql_mode;
use tidb_infoschema::table::{ImmutableKvCache, TableRef};
use tidb_infoschema::tables::index::{
    build_rowcodec_col_info_for_index_columns, try_append_common_handle_rowcodec_col_infos,
};
use tidb_infoschema::tables::{find_primary_index, try_get_common_pk_column_ids};
use tidb_kv::key::{Handle, KeyRange, new_common_handle, new_partition_handle};
use tidb_model::{ColumnInfo, ExtraHandleID, IndexInfo, TableInfo};
use tidb_parser::types::FieldType;
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_store::distsql::table_handles_to_kv_ranges;
use tidb_tablecodec::rowcodec::{
    BytesDecoder, ChunkDecoder, ColInfo, DefBytesFn, field_type_from_model_column, is_new_format,
    new_byte_decoder,
};
use tidb_tablecodec::tablecodec::{
    HandleStatus, cut_row_new, decode_column_value, decode_column_value_with_datum,
    decode_index_handle, decode_index_kv_ex, decode_key_head, decode_row_key, split_index_value,
};
use tidb_types::datum::Datum;
use tidb_types::etc::need_restored_data;
use tidb_types::field_type::new_field_type;

use crate::builder::{get_physical_table_id, new_row_decoder};
use crate::distsql::{IndexLookUpExecutor, IndexReaderExecutor, KvRangesWithPhysicalTblID};
use crate::internal::exec::executor::{self as exec, Executor};
use crate::union_scan::{CompareExec, UnionScanExec};
use tidb_sessionctx::exprctx::ExprContextRef;

/// Streaming row iterator produced by `memTableReader` / `memIndexReader` / `memIndexLookUpReader`.
pub trait MemRowsIter: Send {
    /// Returns the next matching decoded datum row, or `Ok(None)` at EOF.
    // glue: M-IFACE
    fn next(&mut self, eval_ctx: &dyn EvalContext) -> Result<Option<Vec<Datum>>, Error>;
    /// Fills up to `batch_size` rows directly into `req` without per-row `Vec<Datum>` round-trips.
    /// Returns `Ok(true)` if handled, or `Ok(false)` to fall back to [`Self::next`].
    // glue: M-IFACE
    fn next_batch(
        &mut self,
        _eval_ctx: &dyn EvalContext,
        _req: &mut Chunk,
        _batch_size: usize,
    ) -> Result<bool, Error> {
        Ok(false)
    }
    /// Releases any underlying iterator state.
    // glue: M-IFACE
    fn close(&mut self);
}

/// Pre-materialized slice iterator (used when `keep_order && need_extra_sorting` or empty).
pub struct DefaultRowsIter {
    data: Vec<Vec<Datum>>,
    pos: usize,
}

impl DefaultRowsIter {
    // glue: constructor for DefaultRowsIter
    pub fn empty() -> Self {
        Self {
            data: Vec::new(),
            pos: 0,
        }
    }

    // glue: constructor from pre-sorted rows
    pub fn new(data: Vec<Vec<Datum>>) -> Self {
        Self { data, pos: 0 }
    }
}

impl MemRowsIter for DefaultRowsIter {
    // glue: M-IFACE
    fn next(&mut self, _eval_ctx: &dyn EvalContext) -> Result<Option<Vec<Datum>>, Error> {
        if self.pos < self.data.len() {
            let row = std::mem::take(&mut self.data[self.pos]);
            self.pos += 1;
            Ok(Some(row))
        } else {
            Ok(None)
        }
    }

    // glue: M-IFACE
    fn close(&mut self) {
        self.data.clear();
        self.pos = 0;
    }
}

/// Stable fallible merge sort returning the first comparator error without violating
/// `slice::sort_by`'s total-order precondition.
// glue: fallible sort helper matching Go sort.Slice error propagation
fn fallible_merge_sort<T, F>(slice: &mut [T], cmp: &mut F) -> Result<(), Error>
where
    F: FnMut(&T, &T) -> Result<isize, Error>,
{
    let len = slice.len();
    if len <= 1 {
        return Ok(());
    }
    let mid = len / 2;
    fallible_merge_sort(&mut slice[..mid], cmp)?;
    fallible_merge_sort(&mut slice[mid..], cmp)?;

    // Fast path: already in order.
    if cmp(&slice[mid - 1], &slice[mid])? <= 0 {
        return Ok(());
    }

    // Compare using immutable borrows of `slice` to record merge order, then permute in place.
    let mut order = Vec::with_capacity(len);
    let mut left_idx = 0usize;
    let mut right_idx = mid;
    while left_idx < mid && right_idx < len {
        if cmp(&slice[left_idx], &slice[right_idx])? <= 0 {
            order.push(left_idx);
            left_idx += 1;
        } else {
            order.push(right_idx);
            right_idx += 1;
        }
    }
    while left_idx < mid {
        order.push(left_idx);
        left_idx += 1;
    }
    while right_idx < len {
        order.push(right_idx);
        right_idx += 1;
    }

    // Apply the permutation in place via cycle decomposition (no `T: Clone` needed).
    let mut visited = vec![false; len];
    for start in 0..len {
        if visited[start] || order[start] == start {
            visited[start] = true;
            continue;
        }
        let mut cur = start;
        loop {
            visited[cur] = true;
            let next = order[cur];
            if next == start {
                break;
            }
            slice.swap(cur, next);
            cur = next;
        }
    }
    Ok(())
}

/// Owned, zero-copy cursor over a sequence of [`KeyRange`]s inside an [`ImmutableKvCache`].
///
/// Mirrors Go's `txnMemBufferIter` / `getSnapIter` for the read-only cached-table path.
pub(crate) struct CacheRangeIter {
    cache: Option<Arc<ImmutableKvCache>>,
    kv_ranges: Vec<KeyRange>,
    range_idx: usize,
    reverse: bool,
    lo: usize,
    hi: usize,
    inited: bool,
}

impl CacheRangeIter {
    // glue: constructor mirroring newTxnMemBufferIter for ImmutableKvCache
    pub(crate) fn new(
        cache: Option<Arc<ImmutableKvCache>>,
        kv_ranges: Vec<KeyRange>,
        reverse: bool,
    ) -> Self {
        Self {
            cache,
            kv_ranges,
            range_idx: 0,
            reverse,
            lo: 0,
            hi: 0,
            inited: false,
        }
    }

    /// Advances to the next non-empty `(key, value)` entry across `kv_ranges`.
    // glue: zero-allocation step over sorted ImmutableKvCache
    pub(crate) fn next_entry(&mut self) -> Option<(&[u8], &[u8])> {
        let cache = self.cache.as_deref()?;
        loop {
            if !self.inited {
                if self.range_idx >= self.kv_ranges.len() {
                    return None;
                }
                let rg = &self.kv_ranges[self.range_idx];
                self.lo = if rg.start_key.0.is_empty() {
                    0
                } else {
                    cache.partition_point(&rg.start_key.0)
                };
                self.hi = if rg.end_key.0.is_empty() {
                    cache.len()
                } else {
                    cache.partition_point(&rg.end_key.0)
                };
                self.inited = true;
            }
            if self.lo < self.hi {
                let idx = if self.reverse {
                    self.hi -= 1;
                    self.hi
                } else {
                    let i = self.lo;
                    self.lo += 1;
                    i
                };
                if let Some((k, v)) = cache.entry_at(idx) {
                    // Check whether the key was deleted (empty value tombstone).
                    if v.is_empty() {
                        continue;
                    }
                    return Some((k, v));
                }
            } else {
                self.range_idx += 1;
                self.inited = false;
            }
        }
    }

    // glue: release cache Arc
    pub(crate) fn close(&mut self) {
        self.cache = None;
        self.kv_ranges.clear();
        self.range_idx = 0;
        self.lo = 0;
        self.hi = 0;
        self.inited = false;
    }
}

// glue: helper mirroring iterTxnMemBuffer over ImmutableKvCache
fn iter_cache_kv_ranges(
    cache: Option<&Arc<ImmutableKvCache>>,
    kv_ranges: &[KeyRange],
    reverse: bool,
    mut f: impl FnMut(&[u8], &[u8]) -> Result<(), Error>,
) -> Result<(), Error> {
    let Some(cache) = cache else {
        return Ok(());
    };
    for rg in kv_ranges {
        let lo = if rg.start_key.0.is_empty() {
            0
        } else {
            cache.partition_point(&rg.start_key.0)
        };
        let hi = if rg.end_key.0.is_empty() {
            cache.len()
        } else {
            cache.partition_point(&rg.end_key.0)
        };
        if !reverse {
            for idx in lo..hi {
                if let Some((k, v)) = cache.entry_at(idx)
                    && !v.is_empty()
                {
                    f(k, v)?;
                }
            }
        } else {
            for idx in (lo..hi).rev() {
                if let Some((k, v)) = cache.entry_at(idx)
                    && !v.is_empty()
                {
                    f(k, v)?;
                }
            }
        }
    }
    Ok(())
}

/// In-memory index reader over a cached table's [`ImmutableKvCache`] (`mem_reader.go:52`).
pub struct MemIndexReader {
    stmt_ctx: Arc<StatementContext>,
    loc: Arc<Location>,
    index: Arc<IndexInfo>,
    table: Arc<TableInfo>,
    kv_ranges: Vec<KeyRange>,
    conditions: Vec<ExprRef>,
    added_rows: Vec<Vec<Datum>>,
    ret_field_types_val: Vec<FieldType>,
    output_offset: Vec<usize>,
    cache_table: Option<Arc<ImmutableKvCache>>,
    keep_order: bool,
    phys_tbl_id_idx: isize,
    partition_id_map: HashSet<i64>,
    compare_exec: CompareExec,
    buf: [u8; 16],
}

// glue: buildMemIndexReader (`mem_reader.go:73`)
pub(crate) fn build_mem_index_reader(
    us: &UnionScanExec,
    idx_reader: &IndexReaderExecutor,
) -> MemIndexReader {
    let mut kv_ranges = idx_reader.kv_ranges.clone();
    let mut output_offset = Vec::with_capacity(us.columns.len());
    for col in &idx_reader.output_columns {
        output_offset.push(col.index.max(0) as usize);
    }
    if us.compare_exec.desc {
        kv_ranges.reverse();
    }
    let tbl_meta = Arc::clone(idx_reader.table.as_ref().expect("IndexReader table").meta());
    let ret_field_types_val = exec::ret_types(us)
        .iter()
        .map(|ft| (**ft).clone())
        .collect();
    MemIndexReader {
        stmt_ctx: Arc::clone(&us.stmt_ctx),
        loc: Arc::clone(&us.loc),
        index: Arc::clone(&idx_reader.index),
        table: tbl_meta,
        kv_ranges,
        conditions: us.conditions.clone(),
        added_rows: Vec::new(),
        ret_field_types_val,
        output_offset,
        cache_table: us.cache_table.as_ref().map(Arc::clone),
        keep_order: us.keep_order,
        phys_tbl_id_idx: us.phys_tbl_id_idx,
        partition_id_map: us.partition_id_map.clone(),
        compare_exec: us.compare_exec.clone(),
        buf: [0u8; 16],
    }
}

impl MemIndexReader {
    // go: memIndexReader.getMemRowsIter L1 [M-GOCTX]
    pub fn get_mem_rows_iter(
        mut self,
        eval_ctx: &dyn EvalContext,
    ) -> Result<Box<dyn MemRowsIter + Send>, Error> {
        if self.keep_order && self.compare_exec.need_extra_sorting {
            let data = self.get_mem_rows(eval_ctx)?;
            return Ok(Box::new(DefaultRowsIter::new(data)));
        }
        let kv_iter = CacheRangeIter::new(
            self.cache_table.as_ref().map(Arc::clone),
            std::mem::take(&mut self.kv_ranges),
            self.compare_exec.desc,
        );
        let tps = self.get_types();
        let col_infos = build_rowcodec_col_info_for_index_columns(&self.index, &self.table);
        let col_infos = try_append_common_handle_rowcodec_col_infos(col_infos, &self.table);
        let mutable_row = mut_row_from_types(&self.ret_field_types_val);
        Ok(Box::new(MemRowsIterForIndex {
            kv_iter,
            tps,
            mutable_row,
            eval_state: EvalState::new(),
            reader: self,
            col_infos,
        }))
    }

    // go: memIndexReader.getTypes L1
    pub fn get_types(&self) -> Vec<FieldType> {
        let idx_cols = self.index.columns.as_deref().unwrap_or(&[]);
        let tbl_cols = self.table.columns.as_deref().unwrap_or(&[]);
        let mut tps = Vec::with_capacity(idx_cols.len() + 1);
        for col in idx_cols {
            tps.push(tbl_cols[col.offset as usize].field_type.clone());
        }
        if self.table.pk_is_handle {
            for col in tbl_cols {
                if mysql::has_pri_key_flag(col.field_type.get_flag()) {
                    tps.push(col.field_type.clone());
                    break;
                }
            }
        } else if self.table.is_common_handle {
            if let Some(pk_idx) = find_primary_index(&self.table) {
                for pk_col in pk_idx.columns.as_deref().unwrap_or(&[]) {
                    tps.push(tbl_cols[pk_col.offset as usize].field_type.clone());
                }
            }
        } else {
            // ExtraHandle Column tp.
            tps.push(new_field_type(mysql::TypeLonglong));
        }
        tps
    }

    // go: memIndexReader.getMemRows L1 [M-GOCTX]
    pub fn get_mem_rows(&mut self, eval_ctx: &dyn EvalContext) -> Result<Vec<Vec<Datum>>, Error> {
        let tps = self.get_types();
        let col_infos = build_rowcodec_col_info_for_index_columns(&self.index, &self.table);
        let col_infos = try_append_common_handle_rowcodec_col_infos(col_infos, &self.table);
        let mut mutable_row = mut_row_from_types(&self.ret_field_types_val);
        let eval_state = EvalState::new();
        let tc = (!self.conditions.is_empty()).then(|| eval_ctx.type_ctx_ref());
        let cache = self.cache_table.as_ref().map(Arc::clone);
        let kv_ranges = self.kv_ranges.clone();
        let desc = self.compare_exec.desc;
        iter_cache_kv_ranges(cache.as_ref(), &kv_ranges, desc, |key, value| {
            let data = self.decode_index_key_value(key, value, &tps, &col_infos)?;
            if let Some(ref tc) = tc {
                mutable_row.set_datums(&data);
                let (matched, _) = eval_bool_with_type_ctx(
                    eval_ctx,
                    &eval_state,
                    tc,
                    &self.conditions,
                    mutable_row.to_row(),
                )?;
                if !matched {
                    return Ok(());
                }
            }
            self.added_rows.push(data);
            Ok(())
        })?;

        if self.keep_order && self.compare_exec.need_extra_sorting {
            let stmt_ctx = &self.stmt_ctx;
            let ce = &self.compare_exec;
            fallible_merge_sort(&mut self.added_rows, &mut |a, b| ce.compare(stmt_ctx, a, b))?;
        }
        Ok(std::mem::take(&mut self.added_rows))
    }

    // glue: decode index KV directly into a reusable MutRow without allocating Vec<Datum>
    fn decode_index_key_value_into_mut_row(
        &mut self,
        key: &[u8],
        value: &[u8],
        tps: &[FieldType],
        col_infos: &[ColInfo],
        mutable_row: &mut MutRow,
    ) -> Result<(), Error> {
        let cols_len = self.index.columns.as_deref().map_or(0, |c| c.len());
        let mut hd_status = HandleStatus::HandleDefault;
        if let Some(hd_tp) = tps.get(cols_len)
            && mysql::has_unsigned_flag(hd_tp.get_flag())
        {
            hd_status = HandleStatus::HandleIsUnsigned;
        }
        let mut pre_alloc: Vec<Cow<'_, [u8]>> = Vec::with_capacity(cols_len + col_infos.len());
        pre_alloc.resize(cols_len, Cow::Borrowed(&[][..]));
        let values = decode_index_kv_ex(
            key,
            value,
            cols_len,
            hd_status,
            col_infos,
            &self.buf[..0],
            pre_alloc,
        )?;

        let phys_tbl_id_col_idx = if self.phys_tbl_id_idx >= 0 {
            self.output_offset[self.phys_tbl_id_idx as usize]
        } else {
            usize::MAX
        };

        for (i, &raw_offset) in self.output_offset.iter().enumerate() {
            if self.phys_tbl_id_idx == i as isize {
                let (tid, _, _, _) = decode_key_head(key);
                let mut d = Datum::default();
                d.set_int64(tid);
                mutable_row.set_datum(i, &d);
                continue;
            }
            let offset = if raw_offset > phys_tbl_id_col_idx {
                raw_offset - 1
            } else {
                raw_offset
            };
            let d = decode_column_value(&values[offset], &tps[offset], Some(&self.loc))?;
            mutable_row.set_datum(i, &d);
        }
        Ok(())
    }

    // go: memIndexReader.decodeIndexKeyValue L1
    pub fn decode_index_key_value(
        &mut self,
        key: &[u8],
        value: &[u8],
        tps: &[FieldType],
        col_infos: &[ColInfo],
    ) -> Result<Vec<Datum>, Error> {
        let cols_len = self.index.columns.as_deref().map_or(0, |c| c.len());
        let mut hd_status = HandleStatus::HandleDefault;
        if let Some(hd_tp) = tps.get(cols_len)
            && mysql::has_unsigned_flag(hd_tp.get_flag())
        {
            hd_status = HandleStatus::HandleIsUnsigned;
        }
        let mut pre_alloc: Vec<Cow<'_, [u8]>> = Vec::with_capacity(cols_len + col_infos.len());
        pre_alloc.resize(cols_len, Cow::Borrowed(&[][..]));
        let values = decode_index_kv_ex(
            key,
            value,
            cols_len,
            hd_status,
            col_infos,
            &self.buf[..0],
            pre_alloc,
        )?;

        let phys_tbl_id_col_idx = if self.phys_tbl_id_idx >= 0 {
            self.output_offset[self.phys_tbl_id_idx as usize]
        } else {
            usize::MAX
        };

        let mut ds = Vec::with_capacity(self.output_offset.len());
        for (i, &raw_offset) in self.output_offset.iter().enumerate() {
            if self.phys_tbl_id_idx == i as isize {
                let (tid, _, _, _) = decode_key_head(key);
                let mut d = Datum::default();
                d.set_int64(tid);
                ds.push(d);
                continue;
            }
            let offset = if raw_offset > phys_tbl_id_col_idx {
                raw_offset - 1
            } else {
                raw_offset
            };
            let d = decode_column_value(&values[offset], &tps[offset], Some(&self.loc))?;
            ds.push(d);
        }
        Ok(ds)
    }

    // go: memIndexReader.getMemRowsHandle L1
    pub fn get_mem_rows_handle(&self) -> Result<Vec<Handle>, Error> {
        let cols_len = self.index.columns.as_deref().map_or(0, |c| c.len());
        let mut handles = Vec::new();
        iter_cache_kv_ranges(
            self.cache_table.as_ref(),
            &self.kv_ranges,
            self.compare_exec.desc,
            |key, value| {
                let Some(mut handle) = decode_index_handle(key, value, cols_len)? else {
                    return Ok(());
                };
                // For pingcap/tidb#41827: when handle type is YEAR, DecodeIndexHandle returns IntHandle.
                if self.table.is_common_handle && handle.is_int() {
                    let mut d = Datum::default();
                    d.set_int64(handle.int_value());
                    let mut b = Vec::new();
                    if let Err(err) = encode_key(&self.stmt_ctx.time_zone(), &mut b, &[d]) {
                        self.stmt_ctx.handle_error(err)?;
                    }
                    let new_hd = Handle::Common(Arc::new(new_common_handle(b)?));
                    if let Handle::Partition(ph) = handle {
                        handle = Handle::Partition(new_partition_handle(ph.partition_id, new_hd));
                    } else {
                        handle = new_hd;
                    }
                }
                if let Handle::Partition(ref ph) = handle
                    && !self.partition_id_map.contains(&ph.partition_id)
                {
                    return Ok(());
                }
                handles.push(handle);
                Ok(())
            },
        )?;
        Ok(handles)
    }
}

struct MemRowsIterForIndex {
    kv_iter: CacheRangeIter,
    tps: Vec<FieldType>,
    mutable_row: MutRow,
    eval_state: EvalState,
    reader: MemIndexReader,
    col_infos: Vec<ColInfo>,
}

impl MemRowsIter for MemRowsIterForIndex {
    // glue: M-IFACE
    fn next(&mut self, eval_ctx: &dyn EvalContext) -> Result<Option<Vec<Datum>>, Error> {
        let is_global = self.reader.index.global;
        let has_conditions = !self.reader.conditions.is_empty();
        while let Some((key, value)) = self.kv_iter.next_entry() {
            if is_global {
                let split = split_index_value(value);
                let (_, pid) = decode_int(split.partition_id.unwrap_or(&[]))?;
                if !self.reader.partition_id_map.contains(&pid) {
                    continue;
                }
            }
            let data =
                self.reader
                    .decode_index_key_value(key, value, &self.tps, &self.col_infos)?;
            if has_conditions {
                self.mutable_row.set_datums(&data);
                let (matched, _) = eval_bool(
                    eval_ctx,
                    &self.eval_state,
                    &self.reader.conditions,
                    self.mutable_row.to_row(),
                )?;
                if !matched {
                    continue;
                }
            }
            return Ok(Some(data));
        }
        Ok(None)
    }

    // glue: M-IFACE
    fn next_batch(
        &mut self,
        eval_ctx: &dyn EvalContext,
        req: &mut Chunk,
        batch_size: usize,
    ) -> Result<bool, Error> {
        if req.num_cols() != self.reader.ret_field_types_val.len() {
            return Ok(false);
        }
        let is_global = self.reader.index.global;
        let tc = (!self.reader.conditions.is_empty()).then(|| eval_ctx.type_ctx_ref());
        while req.num_rows() < batch_size {
            let Some((key, value)) = self.kv_iter.next_entry() else {
                break;
            };
            if is_global {
                let split = split_index_value(value);
                let (_, pid) = decode_int(split.partition_id.unwrap_or(&[]))?;
                if !self.reader.partition_id_map.contains(&pid) {
                    continue;
                }
            }
            self.reader.decode_index_key_value_into_mut_row(
                key,
                value,
                &self.tps,
                &self.col_infos,
                &mut self.mutable_row,
            )?;
            let row = self.mutable_row.to_row();
            if let Some(ref tc) = tc {
                let (matched, _) = eval_bool_with_type_ctx(
                    eval_ctx,
                    &self.eval_state,
                    tc,
                    &self.reader.conditions,
                    row,
                )?;
                if !matched {
                    continue;
                }
            }
            req.append_row(row);
        }
        Ok(true)
    }

    // glue: M-IFACE
    fn close(&mut self) {
        self.kv_iter.close();
    }
}

/// In-memory table reader over a cached table's [`ImmutableKvCache`] (`mem_reader.go:238`).
pub struct MemTableReader {
    stmt_ctx: Arc<StatementContext>,
    loc: Arc<Location>,
    table: Arc<TableInfo>,
    columns: Vec<Arc<ColumnInfo>>,
    kv_ranges: Vec<KeyRange>,
    conditions: Vec<ExprRef>,
    added_rows: Vec<Vec<Datum>>,
    ret_field_types: Vec<Arc<FieldType>>,
    ret_field_types_val: Vec<FieldType>,
    col_ids: HashMap<i64, usize>,
    rd: BytesDecoder,
    cd: ChunkDecoder,
    pk_col_ids: Vec<i64>,
    cache_table: Option<Arc<ImmutableKvCache>>,
    offsets: Vec<usize>,
    keep_order: bool,
    compare_exec: CompareExec,
}

// glue: getColIDAndPkColIDs (`mem_reader.go:1150`)
fn build_col_id_and_byte_decoder(
    expr_ctx: &ExprContextRef,
    stmt_ctx: &Arc<StatementContext>,
    loc: &Arc<Location>,
    tbl_info: &Arc<TableInfo>,
    columns: &[Arc<ColumnInfo>],
) -> (HashMap<i64, usize>, Vec<i64>, BytesDecoder) {
    let mut col_ids = HashMap::with_capacity(columns.len());
    let mut col_infos = Vec::with_capacity(columns.len());
    for (i, col) in columns.iter().enumerate() {
        col_ids.insert(col.id, i);
        col_infos.push(ColInfo {
            id: col.id,
            is_pk_handle: tbl_info.pk_is_handle
                && mysql::has_pri_key_flag(col.field_type.get_flag()),
            virtual_gen_col: false,
            ft: Arc::new(field_type_from_model_column(col)),
        });
    }
    let mut pk_col_ids = try_get_common_pk_column_ids(tbl_info).unwrap_or_default();
    if pk_col_ids.is_empty() {
        pk_col_ids = vec![-1];
    }
    let cols_owned: Vec<Arc<ColumnInfo>> = columns.iter().map(Arc::clone).collect();
    let ectx = Arc::clone(expr_ctx);
    let sc = Arc::clone(stmt_ctx);
    let def_val: DefBytesFn = Box::new(move |i: usize| -> Result<Vec<u8>, Error> {
        let d = get_col_origin_default_value_without_strict_sql_mode(&*ectx, &cols_owned[i])?;
        let mut buf = Vec::new();
        if let Err(err) = encode_value(&sc.time_zone(), &mut buf, &[d]) {
            sc.handle_error(err)?;
        }
        Ok(buf)
    });
    let rd = new_byte_decoder(
        col_infos,
        pk_col_ids.clone(),
        Some(def_val),
        Some(Arc::clone(loc)),
    );
    (col_ids, pk_col_ids, rd)
}

// glue: buildMemTableReader (`mem_reader.go:262`)
pub(crate) fn build_mem_table_reader(
    us: &UnionScanExec,
    mut kv_ranges: Vec<KeyRange>,
) -> MemTableReader {
    let tbl_meta = Arc::clone(us.table.as_ref().expect("UnionScan table").meta());
    let (col_ids, pk_col_ids, rd) =
        build_col_id_and_byte_decoder(&us.expr_ctx, &us.stmt_ctx, &us.loc, &tbl_meta, &us.columns);
    let us_schema = us.schema();
    let cd = new_row_decoder(&us.expr_ctx, Arc::clone(&us.loc), &us_schema, &tbl_meta);
    if us.compare_exec.desc {
        kv_ranges.reverse();
    }
    let offsets: Vec<usize> = us.columns.iter().map(|c| col_ids[&c.id]).collect();
    let ret_field_types = exec::ret_types(us).to_vec();
    let ret_field_types_val = ret_field_types.iter().map(|ft| (**ft).clone()).collect();
    MemTableReader {
        stmt_ctx: Arc::clone(&us.stmt_ctx),
        loc: Arc::clone(&us.loc),
        table: tbl_meta,
        columns: us.columns.clone(),
        kv_ranges,
        conditions: us.conditions.clone(),
        added_rows: Vec::new(),
        ret_field_types,
        ret_field_types_val,
        col_ids,
        rd,
        cd,
        pk_col_ids,
        cache_table: us.cache_table.as_ref().map(Arc::clone),
        offsets,
        keep_order: us.keep_order,
        compare_exec: us.compare_exec.clone(),
    }
}

impl MemTableReader {
    // go: memTableReader.getMemRowsIter L1 [M-GOCTX]
    pub fn get_mem_rows_iter(
        mut self,
        eval_ctx: &dyn EvalContext,
    ) -> Result<Box<dyn MemRowsIter + Send>, Error> {
        if self.keep_order && self.compare_exec.need_extra_sorting {
            let data = self.get_mem_rows(eval_ctx)?;
            return Ok(Box::new(DefaultRowsIter::new(data)));
        }
        let kv_iter = CacheRangeIter::new(
            self.cache_table.as_ref().map(Arc::clone),
            std::mem::take(&mut self.kv_ranges),
            self.compare_exec.desc,
        );
        let chk = chunk::new(&self.ret_field_types, 1, 1);
        let datum_row = vec![Datum::default(); self.ret_field_types.len()];
        Ok(Box::new(MemRowsIterForTable {
            kv_iter,
            chk,
            datum_row,
            eval_state: EvalState::new(),
            reader: self,
        }))
    }

    // go: memTableReader.getMemRows L1 [M-GOCTX]
    pub fn get_mem_rows(&mut self, eval_ctx: &dyn EvalContext) -> Result<Vec<Vec<Datum>>, Error> {
        let mut mutable_row = mut_row_from_types(&self.ret_field_types_val);
        let eval_state = EvalState::new();
        let tc = (!self.conditions.is_empty()).then(|| eval_ctx.type_ctx_ref());
        let cache = self.cache_table.as_ref().map(Arc::clone);
        let kv_ranges = self.kv_ranges.clone();
        let desc = self.compare_exec.desc;
        iter_cache_kv_ranges(cache.as_ref(), &kv_ranges, desc, |key, value| {
            let mut result_row = vec![Datum::default(); self.columns.len()];
            self.decode_record_key_value(key, value, &mut result_row)?;
            if let Some(ref tc) = tc {
                mutable_row.set_datums(&result_row);
                let (matched, _) = eval_bool_with_type_ctx(
                    eval_ctx,
                    &eval_state,
                    tc,
                    &self.conditions,
                    mutable_row.to_row(),
                )?;
                if !matched {
                    return Ok(());
                }
            }
            self.added_rows.push(result_row);
            Ok(())
        })?;

        if self.keep_order && self.compare_exec.need_extra_sorting {
            let stmt_ctx = &self.stmt_ctx;
            let ce = &self.compare_exec;
            fallible_merge_sort(&mut self.added_rows, &mut |a, b| ce.compare(stmt_ctx, a, b))?;
        }
        Ok(std::mem::take(&mut self.added_rows))
    }

    // go: memTableReader.decodeRecordKeyValue L1
    pub fn decode_record_key_value(
        &self,
        key: &[u8],
        value: &[u8],
        result_rows: &mut [Datum],
    ) -> Result<(), Error> {
        let handle = decode_row_key(key)?;
        self.decode_row_data(&handle, value, result_rows)
    }

    // go: memTableReader.decodeRowData L1
    pub fn decode_row_data(
        &self,
        handle: &Handle,
        value: &[u8],
        result_rows: &mut [Datum],
    ) -> Result<(), Error> {
        let values = self.get_row_data(handle, value)?;
        for (i, col) in self.columns.iter().enumerate() {
            let mut datum = Datum::default();
            decode_column_value_with_datum(
                &values[self.offsets[i]],
                &col.field_type,
                Some(&self.loc),
                &mut datum,
            )?;
            result_rows[i] = datum;
        }
        Ok(())
    }

    // go: memTableReader.getRowData L1
    pub fn get_row_data(&self, handle: &Handle, value: &[u8]) -> Result<Vec<Vec<u8>>, Error> {
        if is_new_format(value) {
            return self
                .rd
                .decode_to_bytes(&self.col_ids, Some(handle), value, &[]);
        }
        let cut = cut_row_new(value, &self.col_ids)?;
        let mut values: Vec<Vec<u8>> = if cut.is_empty() {
            vec![Vec::new(); self.col_ids.len()]
        } else {
            cut.into_iter().map(|s| s.to_vec()).collect()
        };
        for col in &self.columns {
            let id = col.id;
            let offset = self.col_ids[&id];
            if self.table.is_common_handle {
                for (i, &col_id) in self.pk_col_ids.iter().enumerate() {
                    if col_id == col.id
                        && !need_restored_data(&col.field_type)
                        && values[offset].is_empty()
                    {
                        values[offset] = handle.encoded_col(i as isize).to_vec();
                        break;
                    }
                }
            } else if (self.table.pk_is_handle
                && mysql::has_pri_key_flag(col.field_type.get_flag()))
                || id == ExtraHandleID as i64
            {
                let mut handle_datum = Datum::default();
                if mysql::has_unsigned_flag(col.field_type.get_flag()) {
                    handle_datum.set_uint64(handle.int_value() as u64);
                } else {
                    handle_datum.set_int64(handle.int_value());
                }
                let mut handle_data = Vec::new();
                if let Err(err) = encode_value(
                    &self.stmt_ctx.time_zone(),
                    &mut handle_data,
                    &[handle_datum],
                ) {
                    self.stmt_ctx.handle_error(err)?;
                }
                values[offset] = handle_data;
                continue;
            }
            if !values[offset].is_empty() {
                continue;
            }
            values[offset] = vec![NilFlag];
        }
        Ok(values)
    }

    // go: memTableReader.getMemRowsHandle L1
    pub fn get_mem_rows_handle(&self) -> Result<Vec<Handle>, Error> {
        let mut handles = Vec::new();
        iter_cache_kv_ranges(
            self.cache_table.as_ref(),
            &self.kv_ranges,
            self.compare_exec.desc,
            |key, _| {
                handles.push(decode_row_key(key)?);
                Ok(())
            },
        )?;
        Ok(handles)
    }
}

struct MemRowsIterForTable {
    kv_iter: CacheRangeIter,
    chk: Chunk,
    datum_row: Vec<Datum>,
    eval_state: EvalState,
    reader: MemTableReader,
}

impl MemRowsIter for MemRowsIterForTable {
    // glue: M-IFACE
    fn next(&mut self, eval_ctx: &dyn EvalContext) -> Result<Option<Vec<Datum>>, Error> {
        let has_conditions = !self.reader.conditions.is_empty();
        while let Some((key, value)) = self.kv_iter.next_entry() {
            let handle = decode_row_key(key)?;
            self.chk.reset();
            if !is_new_format(value) {
                let mut row = vec![Datum::default(); self.reader.columns.len()];
                self.reader.decode_row_data(&handle, value, &mut row)?;
                if has_conditions {
                    let mut mr = mut_row_from_types(&self.reader.ret_field_types_val);
                    mr.set_datums(&row);
                    let (matched, _) = eval_bool(
                        eval_ctx,
                        &self.eval_state,
                        &self.reader.conditions,
                        mr.to_row(),
                    )?;
                    if !matched {
                        continue;
                    }
                }
                return Ok(Some(row));
            }
            self.reader
                .cd
                .decode_to_chunk(value, 0, Some(&handle), &mut self.chk)?;
            let row = self.chk.get_row(0);
            if has_conditions {
                let (matched, _) =
                    eval_bool(eval_ctx, &self.eval_state, &self.reader.conditions, row)?;
                if !matched {
                    continue;
                }
            }
            let out = row
                .get_datum_row_with_buffer(&self.reader.ret_field_types_val, &mut self.datum_row);
            return Ok(Some(out.to_vec()));
        }
        Ok(None)
    }

    // glue: M-IFACE
    fn next_batch(
        &mut self,
        eval_ctx: &dyn EvalContext,
        req: &mut Chunk,
        batch_size: usize,
    ) -> Result<bool, Error> {
        if req.num_cols() != self.reader.ret_field_types.len() {
            return Ok(false);
        }
        let tc = (!self.reader.conditions.is_empty()).then(|| eval_ctx.type_ctx_ref());
        let mut old_fmt_mr: Option<MutRow> = None;
        while req.num_rows() < batch_size {
            let Some((key, value)) = self.kv_iter.next_entry() else {
                break;
            };
            let handle = decode_row_key(key)?;
            if !is_new_format(value) {
                if self.datum_row.len() != self.reader.columns.len() {
                    self.datum_row
                        .resize(self.reader.columns.len(), Datum::default());
                }
                self.reader
                    .decode_row_data(&handle, value, &mut self.datum_row)?;
                let mr = old_fmt_mr
                    .get_or_insert_with(|| mut_row_from_types(&self.reader.ret_field_types_val));
                mr.set_datums(&self.datum_row);
                let row = mr.to_row();
                if let Some(ref tc) = tc {
                    let (matched, _) = eval_bool_with_type_ctx(
                        eval_ctx,
                        &self.eval_state,
                        tc,
                        &self.reader.conditions,
                        row,
                    )?;
                    if !matched {
                        continue;
                    }
                }
                req.append_row(row);
                continue;
            }
            if let Some(ref tc) = tc {
                self.chk.reset();
                self.reader
                    .cd
                    .decode_to_chunk(value, 0, Some(&handle), &mut self.chk)?;
                let row = self.chk.get_row(0);
                let (matched, _) = eval_bool_with_type_ctx(
                    eval_ctx,
                    &self.eval_state,
                    tc,
                    &self.reader.conditions,
                    row,
                )?;
                if !matched {
                    continue;
                }
                req.append_row(row);
            } else {
                self.reader
                    .cd
                    .decode_to_chunk(value, 0, Some(&handle), req)?;
            }
        }
        Ok(true)
    }

    // glue: M-IFACE
    fn close(&mut self) {
        self.kv_iter.close();
    }
}

/// In-memory index-lookup reader over a cached table's [`ImmutableKvCache`] (`mem_reader.go:692`).
pub struct MemIndexLookUpReader {
    expr_ctx: ExprContextRef,
    stmt_ctx: Arc<StatementContext>,
    loc: Arc<Location>,
    columns: Vec<Arc<ColumnInfo>>,
    table: TableRef,
    conditions: Vec<ExprRef>,
    ret_field_types: Vec<Arc<FieldType>>,
    ret_field_types_val: Vec<FieldType>,
    schema: Schema,
    idx_reader: MemIndexReader,
    grouped_kv_ranges: Vec<KvRangesWithPhysicalTblID>,
    cache_table: Option<Arc<ImmutableKvCache>>,
    keep_order: bool,
    compare_exec: CompareExec,
}

// glue: buildMemIndexLookUpReader (`mem_reader.go:711`)
pub(crate) fn build_mem_index_look_up_reader(
    us: &UnionScanExec,
    idx_lookup: &IndexLookUpExecutor,
) -> MemIndexLookUpReader {
    let table = Arc::clone(idx_lookup.table.as_ref().expect("IndexLookUp table"));
    let idx_cols_len = idx_lookup.index.columns.as_deref().map_or(0, |c| c.len());
    let ret_field_types = exec::ret_types(us).to_vec();
    let ret_field_types_val: Vec<FieldType> =
        ret_field_types.iter().map(|ft| (**ft).clone()).collect();
    // Note: Go leaves memIdxReader.desc = false (zero value of compareExec) so handles are read
    // in ascending index order and then tblKVRanges is reversed when m.desc is true.
    let mem_idx_reader = MemIndexReader {
        stmt_ctx: Arc::clone(&us.stmt_ctx),
        loc: Arc::clone(&us.loc),
        index: Arc::clone(&idx_lookup.index),
        table: Arc::clone(table.meta()),
        kv_ranges: Vec::new(),
        conditions: Vec::new(),
        added_rows: Vec::new(),
        ret_field_types_val: ret_field_types_val.clone(),
        output_offset: vec![idx_cols_len],
        cache_table: us.cache_table.as_ref().map(Arc::clone),
        keep_order: false,
        phys_tbl_id_idx: -1,
        partition_id_map: us.partition_id_map.clone(),
        compare_exec: CompareExec::default(),
        buf: [0u8; 16],
    };
    MemIndexLookUpReader {
        expr_ctx: Arc::clone(&us.expr_ctx),
        stmt_ctx: Arc::clone(&us.stmt_ctx),
        loc: Arc::clone(&us.loc),
        columns: idx_lookup.columns.clone(),
        table,
        conditions: us.conditions.clone(),
        ret_field_types,
        ret_field_types_val,
        schema: us.schema(),
        idx_reader: mem_idx_reader,
        grouped_kv_ranges: idx_lookup.grouped_kv_ranges.clone(),
        cache_table: us.cache_table.as_ref().map(Arc::clone),
        keep_order: idx_lookup.keep_order,
        compare_exec: us.compare_exec.clone(),
    }
}

impl MemIndexLookUpReader {
    // go: memIndexLookUpReader.getMemRowsIter L1 [M-GOCTX]
    pub fn get_mem_rows_iter(
        mut self,
        eval_ctx: &dyn EvalContext,
    ) -> Result<Box<dyn MemRowsIter + Send>, Error> {
        let mut kv_ranges_per_part: Vec<Vec<KeyRange>> = Vec::new();
        let mut physical_table_ids: Vec<i64> = Vec::new();
        if !self.grouped_kv_ranges.is_empty() {
            for pr in &self.grouped_kv_ranges {
                kv_ranges_per_part.push(pr.key_ranges.clone());
                physical_table_ids.push(pr.physical_table_id);
            }
        } else {
            kv_ranges_per_part.push(std::mem::take(&mut self.idx_reader.kv_ranges));
            physical_table_ids.push(get_physical_table_id(self.table.as_ref()));
        }

        let mut tbl_kv_ranges: Vec<KeyRange> = Vec::new();
        let mut num_handles = 0usize;
        for (i, ranges) in kv_ranges_per_part.into_iter().enumerate() {
            self.idx_reader.kv_ranges = ranges;
            let handles = self.idx_reader.get_mem_rows_handle()?;
            if handles.is_empty() {
                continue;
            }
            num_handles += handles.len();
            let (row_ranges, _) = table_handles_to_kv_ranges(physical_table_ids[i], &handles);
            tbl_kv_ranges.extend(row_ranges);
        }
        if num_handles == 0 {
            return Ok(Box::new(DefaultRowsIter::empty()));
        }
        if self.compare_exec.desc {
            tbl_kv_ranges.reverse();
        }

        let tbl_meta = Arc::clone(self.table.meta());
        let (col_ids, pk_col_ids, rd) = build_col_id_and_byte_decoder(
            &self.expr_ctx,
            &self.stmt_ctx,
            &self.loc,
            &tbl_meta,
            &self.columns,
        );
        let cd = new_row_decoder(
            &self.expr_ctx,
            Arc::clone(&self.loc),
            &self.schema,
            &tbl_meta,
        );
        let offsets: Vec<usize> = self.columns.iter().map(|c| col_ids[&c.id]).collect();
        let mem_tbl_reader = MemTableReader {
            stmt_ctx: Arc::clone(&self.stmt_ctx),
            loc: Arc::clone(&self.loc),
            table: tbl_meta,
            columns: self.columns,
            kv_ranges: tbl_kv_ranges,
            conditions: self.conditions,
            added_rows: Vec::with_capacity(num_handles),
            ret_field_types: self.ret_field_types,
            ret_field_types_val: self.ret_field_types_val,
            col_ids,
            rd,
            cd,
            pk_col_ids,
            cache_table: self.cache_table,
            offsets,
            keep_order: self.keep_order,
            compare_exec: self.compare_exec,
        };
        mem_tbl_reader.get_mem_rows_iter(eval_ctx)
    }

    // go: memIndexLookUpReader.getMemRowsHandle L1
    pub fn get_mem_rows_handle(&self) -> Result<Vec<Handle>, Error> {
        Err(tidb_base::errors::new(
            "getMemRowsHandle has not been implemented for memIndexLookUpReader",
        ))
    }
}
