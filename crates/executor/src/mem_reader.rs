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
use tidb_codec::number::{decode_int, encode_int};
use tidb_codec::{encode_key, encode_value};
use tidb_expression::chunk_executor::vectorized_filter;
use tidb_expression::eval::RpnState;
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
use tidb_tablecodec::rowcodec::{
    BytesDecoder, ChunkDecoder, ChunkDecoderMeta, ColInfo, DefBytesFn,
    field_type_from_model_column, is_new_format, new_byte_decoder,
};
use tidb_tablecodec::tablecodec::{
    HandleStatus, append_table_record_prefix, cut_row_new, decode_column_value,
    decode_column_value_with_datum, decode_index_handle, decode_index_kv_ex, decode_key_head,
    decode_row_key, split_index_value,
};
use tidb_types::datum::Datum;
use tidb_types::etc::need_restored_data;
use tidb_types::field_type::new_field_type;

use crate::builder::{
    chunk_decoder_meta_matches, get_physical_table_id, new_mem_row_decoder_with_meta,
};
use crate::distsql::{IndexLookUpExecutor, IndexReaderExecutor, KvRangesWithPhysicalTblID};
use crate::internal::exec::executor::{self as exec, Executor, RetFieldTypes};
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
    // go: defaultRowsIter.Next L1
    fn next(&mut self, _eval_ctx: &dyn EvalContext) -> Result<Option<Vec<Datum>>, Error> {
        if self.pos < self.data.len() {
            let row = std::mem::take(&mut self.data[self.pos]);
            self.pos += 1;
            Ok(Some(row))
        } else {
            Ok(None)
        }
    }

    // go: defaultRowsIter.Close L1
    fn close(&mut self) {
        self.data.clear();
        self.pos = 0;
    }
}

/// Pre-sorted [`Chunk`]-backed row iterator for `MemTableReader` / `MemIndexLookUpReader`
/// when `keep_order && need_extra_sorting` (`#658` Item 3, `rs-native-opt`).
///
/// Decodes row-v2 directly into a single `Chunk` via `ChunkDecoder` (with lazy row-v1 fallback),
/// sorts a lightweight `order: Vec<usize>` via [`CompareExec::compare_rows`], and streams batches
/// into `req` — taking an O(1) `req.swap_columns` fast path only when already in identity order
/// and `total_rows <= batch_size.min(req.required_rows())`.
struct SortedChunkRowsIter {
    chk: Chunk,
    order: Vec<usize>,
    is_identity_order: bool,
    total_rows: usize,
    pos: usize,
    ret_field_types: RetFieldTypes,
    ret_field_types_val: Vec<FieldType>,
    datum_row: Vec<Datum>,
}

impl MemRowsIter for SortedChunkRowsIter {
    // glue: M-IFACE (fallback for virtual columns / post-virtual predicates)
    fn next(&mut self, _eval_ctx: &dyn EvalContext) -> Result<Option<Vec<Datum>>, Error> {
        if self.pos >= self.total_rows {
            return Ok(None);
        }
        let row_idx = if self.is_identity_order {
            self.pos
        } else {
            self.order[self.pos]
        };
        self.pos += 1;
        if self.ret_field_types_val.is_empty() && !self.ret_field_types.is_empty() {
            self.ret_field_types_val = self
                .ret_field_types
                .iter()
                .map(|ft| (**ft).clone())
                .collect();
        }
        if self.datum_row.len() != self.ret_field_types_val.len() {
            self.datum_row
                .resize(self.ret_field_types_val.len(), Datum::default());
        }
        let out = self
            .chk
            .get_row(row_idx)
            .get_datum_row_with_buffer(&self.ret_field_types_val, &mut self.datum_row);
        Ok(Some(out.to_vec()))
    }

    // glue: M-IFACE (zero-Datum direct batch path with LIMIT/required_rows-safe swap_columns)
    fn next_batch(
        &mut self,
        _eval_ctx: &dyn EvalContext,
        req: &mut Chunk,
        batch_size: usize,
    ) -> Result<bool, Error> {
        if req.num_cols() != self.ret_field_types.len() {
            return Ok(false);
        }
        if self.pos >= self.total_rows {
            return Ok(true);
        }
        let limit = batch_size.min(req.required_rows());
        if limit == 0 {
            return Ok(true);
        }
        if self.is_identity_order
            && self.pos == 0
            && req.num_rows() == 0
            && self.total_rows <= limit
            && req.num_cols() == self.chk.num_cols()
        {
            req.swap_columns(&mut self.chk);
            self.pos = self.total_rows;
            return Ok(true);
        }
        while self.pos < self.total_rows && req.num_rows() < limit {
            let row_idx = if self.is_identity_order {
                self.pos
            } else {
                self.order[self.pos]
            };
            self.pos += 1;
            req.append_row(self.chk.get_row(row_idx));
        }
        Ok(true)
    }

    // glue: M-IFACE
    fn close(&mut self) {
        self.chk.reset();
        self.order.clear();
        self.total_rows = 0;
        self.pos = 0;
        self.datum_row.clear();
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

/// Owned, zero-copy cursor over pre-resolved [`ImmutableKvCache`] entry indices produced by
/// sorted batch lookup (`D16.1 Item 2`, `rs-native-opt`).
pub(crate) struct CacheIndexIter {
    cache: Option<Arc<ImmutableKvCache>>,
    indices: Vec<usize>,
    pos: usize,
}

impl CacheIndexIter {
    // glue: constructor for pre-resolved index cursor (D16.1 Item 2, rs-native-opt)
    pub(crate) fn new(cache: Option<Arc<ImmutableKvCache>>, indices: Vec<usize>) -> Self {
        Self {
            cache,
            indices,
            pos: 0,
        }
    }

    // glue: step to next pre-filtered cache entry by resolved index (D16.1 Item 2)
    #[inline]
    pub(crate) fn next_entry(&mut self) -> Option<(&[u8], &[u8])> {
        let cache = self.cache.as_deref()?;
        while self.pos < self.indices.len() {
            let idx = self.indices[self.pos];
            self.pos += 1;
            if let Some((k, v)) = cache.entry_at(idx) {
                debug_assert!(
                    !v.is_empty(),
                    "CacheIndexIter expects non-tombstone indices"
                );
                return Some((k, v));
            }
        }
        None
    }

    // glue: release cache Arc and resolved indices
    pub(crate) fn close(&mut self) {
        self.cache = None;
        self.indices.clear();
        self.pos = 0;
    }
}

/// Entry cursor for [`MemRowsIterForTable`]: either range-based (`CacheRangeIter`) or
/// pre-resolved batch indices (`CacheIndexIter`).
pub(crate) enum TableCacheIter {
    Range(CacheRangeIter),
    Indices(CacheIndexIter),
}

impl TableCacheIter {
    // glue: dispatch next_entry to range or index cursor (D16.1 Item 2)
    #[inline]
    pub(crate) fn next_entry(&mut self) -> Option<(&[u8], &[u8])> {
        match self {
            Self::Range(it) => it.next_entry(),
            Self::Indices(it) => it.next_entry(),
        }
    }

    /// Exact number of remaining candidate entries when backed by pre-resolved batch indices,
    /// or `None` for range cursors whose cardinality is not known upfront.
    // glue: upper-bound row count for right-sizing scratch filter chunk (#1415)
    #[inline]
    pub(crate) fn remaining_exact(&self) -> Option<usize> {
        match self {
            Self::Range(_) => None,
            Self::Indices(it) => Some(it.indices.len().saturating_sub(it.pos)),
        }
    }

    // glue: release underlying cursor
    pub(crate) fn close(&mut self) {
        match self {
            Self::Range(it) => it.close(),
            Self::Indices(it) => it.close(),
        }
    }
}

// go: getSnapIter L2 (cacheTable != nil branch only; read-only server has empty txn MemBuffer and no local temporary tables)
fn cache_kv_range_bounds(cache: &ImmutableKvCache, rg: &KeyRange) -> (usize, usize) {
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
    (lo, hi)
}

// go: iterTxnMemBuffer L2 (read-only server has empty txn MemBuffer and no local temp tables; iterates ImmutableKvCache ranges directly)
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
        let (lo, hi) = cache_kv_range_bounds(cache, rg);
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

// go: buildMemIndexReader L2 (read-only ImmutableKvCache reader; tracing region handled by caller UnionScanExec)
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
    // go: memRowsIterForIndex.Next L2 (streams directly from ImmutableKvCache via CacheRangeIter)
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

    // go: memRowsIterForIndex.Close L1
    fn close(&mut self) {
        self.kv_iter.close();
    }
}

/// Lazily-initialized pre-v2 (old row format) decoder state for [`MemTableReader`].
/// Modern TiDB v2 rows decode via `ChunkDecoder` directly and never need this state (#1415).
struct OldFormatDecoder {
    col_ids: HashMap<i64, usize>,
    rd: BytesDecoder,
    pk_col_ids: Vec<i64>,
    offsets: Vec<usize>,
}

/// In-memory table reader over a cached table's [`ImmutableKvCache`] (`mem_reader.go:238`).
pub struct MemTableReader {
    expr_ctx: ExprContextRef,
    stmt_ctx: Arc<StatementContext>,
    loc: Arc<Location>,
    table: Arc<TableInfo>,
    columns: tidb_model::ColInfos,
    kv_ranges: Vec<KeyRange>,
    conditions: Vec<ExprRef>,
    added_rows: Vec<Vec<Datum>>,
    ret_field_types: RetFieldTypes,
    ret_field_types_val: Vec<FieldType>,
    old_fmt: Option<OldFormatDecoder>,
    cd: ChunkDecoder,
    cache_table: Option<Arc<ImmutableKvCache>>,
    keep_order: bool,
    compare_exec: CompareExec,
    enable_vectorized_expression: bool,
}

/// Reports whether `data` already holds a non-empty encoded byte slice for column `id`
/// (`mem_reader.go:575` `hasColVal`).
// go: hasColVal L1
#[inline]
fn has_col_val(data: &[Vec<u8>], col_ids: &HashMap<i64, usize>, id: i64) -> bool {
    col_ids.get(&id).is_some_and(|&off| !data[off].is_empty())
}

// go: getColIDAndPkColIDs L2 (builds col_ids map, pk_col_ids, and BytesDecoder without SessionContext)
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

// go: buildMemTableReader L2 (read-only ImmutableKvCache reader; tracing region handled by caller UnionScanExec)
pub(crate) fn build_mem_table_reader(
    us: &UnionScanExec,
    mut kv_ranges: Vec<KeyRange>,
) -> MemTableReader {
    let tbl_meta = Arc::clone(us.table.as_ref().expect("UnionScan table").meta());
    let ret_field_types = Arc::clone(us.base.base.meta.ret_field_types_arc());
    let cd = new_mem_row_decoder_with_meta(
        &us.expr_ctx,
        Arc::clone(&us.loc),
        || {
            us.base
                .base
                .meta
                .get_schema()
                .map(Cow::Borrowed)
                .unwrap_or_else(|| Cow::Owned(us.schema()))
        },
        &tbl_meta,
        ret_field_types.len(),
        us.row_decoder_meta.clone(),
    );
    if us.compare_exec.desc {
        kv_ranges.reverse();
    }
    MemTableReader {
        expr_ctx: Arc::clone(&us.expr_ctx),
        stmt_ctx: Arc::clone(&us.stmt_ctx),
        loc: Arc::clone(&us.loc),
        table: tbl_meta,
        columns: us.columns.clone(),
        kv_ranges,
        conditions: us.conditions.clone(),
        added_rows: Vec::new(),
        ret_field_types,
        ret_field_types_val: Vec::new(),
        old_fmt: None,
        cd,
        cache_table: us.cache_table.as_ref().map(Arc::clone),
        keep_order: us.keep_order,
        compare_exec: us.compare_exec.clone(),
        enable_vectorized_expression: us.enable_vectorized_expression,
    }
}

/// Batch size for vectorized predicate filtering in [`MemRowsIterForTable::next_batch`]
/// (`D16.1 Item 3`, `rs-native-opt`).
const FILTER_BATCH_SIZE: usize = 1024;

impl MemTableReader {
    // glue: lazily materialize owned FieldTypes only for legacy next()/old-format/sort paths (#1415)
    fn ensure_ret_field_types_val(&mut self) -> &[FieldType] {
        if self.ret_field_types_val.is_empty() && !self.ret_field_types.is_empty() {
            self.ret_field_types_val = self
                .ret_field_types
                .iter()
                .map(|ft| (**ft).clone())
                .collect();
        }
        &self.ret_field_types_val
    }

    // glue: lazily initialize pre-v2 BytesDecoder state only when old-format rows or get_mem_rows run (#1415)
    fn ensure_old_fmt(&mut self) -> &OldFormatDecoder {
        if self.old_fmt.is_none() {
            let (col_ids, pk_col_ids, rd) = build_col_id_and_byte_decoder(
                &self.expr_ctx,
                &self.stmt_ctx,
                &self.loc,
                &self.table,
                &self.columns,
            );
            let offsets: Vec<usize> = self.columns.iter().map(|c| col_ids[&c.id]).collect();
            self.old_fmt = Some(OldFormatDecoder {
                col_ids,
                rd,
                pk_col_ids,
                offsets,
            });
        }
        self.old_fmt.as_ref().expect("initialized above")
    }

    // go: memTableReader.getMemRowsIter L1 [M-GOCTX]
    pub fn get_mem_rows_iter(
        mut self,
        eval_ctx: &dyn EvalContext,
    ) -> Result<Box<dyn MemRowsIter + Send>, Error> {
        if self.keep_order && self.compare_exec.need_extra_sorting {
            if self.ret_field_types.is_empty() {
                let data = self.get_mem_rows(eval_ctx)?;
                return Ok(Box::new(DefaultRowsIter::new(data)));
            }
            return self.get_mem_chunk_iter(eval_ctx);
        }
        let kv_iter = TableCacheIter::Range(CacheRangeIter::new(
            self.cache_table.as_ref().map(Arc::clone),
            std::mem::take(&mut self.kv_ranges),
            self.compare_exec.desc,
        ));
        Ok(Box::new(MemRowsIterForTable {
            kv_iter,
            chk: None,
            datum_row: Vec::new(),
            eval_state: EvalState::new(),
            selected: Vec::new(),
            rpn: RpnState::default(),
            tried_single_row_direct: false,
            reader: self,
        }))
    }

    /// Streams rows from pre-resolved [`ImmutableKvCache`] entry indices (D16.1 Item 2,
    /// `rs-native-opt`), using [`SortedChunkRowsIter`] on the `keep_order && need_extra_sorting`
    /// path (`#658` Item 3, `rs-native-opt`).
    // glue: MemTableReader iterator over pre-resolved batch lookup indices (D16.1 Item 2 / #658 Item 3)
    fn get_mem_rows_iter_from_indices(
        mut self,
        eval_ctx: &dyn EvalContext,
        indices: Vec<usize>,
    ) -> Result<Box<dyn MemRowsIter + Send>, Error> {
        if self.keep_order && self.compare_exec.need_extra_sorting {
            if self.ret_field_types.is_empty() {
                let data = self.get_mem_rows_from_indices(eval_ctx, &indices)?;
                return Ok(Box::new(DefaultRowsIter::new(data)));
            }
            return self.get_mem_chunk_iter_from_indices(eval_ctx, &indices);
        }
        let kv_iter = TableCacheIter::Indices(CacheIndexIter::new(
            self.cache_table.as_ref().map(Arc::clone),
            indices,
        ));
        Ok(Box::new(MemRowsIterForTable {
            kv_iter,
            chk: None,
            datum_row: Vec::new(),
            eval_state: EvalState::new(),
            selected: Vec::new(),
            rpn: RpnState::default(),
            tried_single_row_direct: false,
            reader: self,
        }))
    }

    /// Direct row-v2-to-`Chunk` decode, filter, and index-order merge-sort path for
    /// `keep_order && need_extra_sorting` (`#658` Item 3, `rs-native-opt`), departing from
    /// Go `memTableReader.getMemRows` (`pkg/executor/mem_reader.go:303-336`) by avoiding
    /// `BytesDecoder`, `Vec<Vec<u8>>`, `Vec<Vec<Datum>>`, and per-row `MutRow` round-trips.
    // glue: direct Chunk decode + CompareExec::compare_rows sort for keep_order && need_extra_sorting (#658 Item 3, rs-native-opt)
    fn collect_mem_chunk_with<F>(
        &mut self,
        eval_ctx: &dyn EvalContext,
        hint_rows: Option<usize>,
        visit: F,
    ) -> Result<Box<dyn MemRowsIter + Send>, Error>
    where
        F: FnOnce(&mut dyn FnMut(&[u8], &[u8]) -> Result<(), Error>) -> Result<(), Error>,
    {
        let init_cap = hint_rows.unwrap_or(32).clamp(1, FILTER_BATCH_SIZE);
        let mut out_chk = chunk::new(&self.ret_field_types, init_cap, init_cap);
        let mut scratch_chk: Option<Chunk> = None;
        let mut old_fmt_mr: Option<MutRow> = None;
        let mut datum_row: Vec<Datum> = Vec::new();
        let eval_state = EvalState::new();
        let mut selected: Vec<bool> = Vec::new();
        let mut rpn = RpnState::default();
        let has_conditions = !self.conditions.is_empty();
        let tc = has_conditions.then(|| eval_ctx.type_ctx_ref());

        let mut push_entry = |key: &[u8], value: &[u8]| -> Result<(), Error> {
            let handle = decode_row_key(key)?;
            if !is_new_format(value) {
                if let Some(ref mut scratch) = scratch_chk {
                    flush_filtered_chunk(
                        eval_ctx,
                        &eval_state,
                        tc.as_ref().expect("tc present when scratch_chk used"),
                        &mut rpn,
                        self.enable_vectorized_expression,
                        &self.conditions,
                        scratch,
                        &mut selected,
                        &mut out_chk,
                    )?;
                }
                if datum_row.len() != self.columns.len() {
                    datum_row.resize(self.columns.len(), Datum::default());
                }
                self.decode_row_data(&handle, value, &mut datum_row)?;
                let ret_fts = self.ensure_ret_field_types_val();
                let mr = old_fmt_mr.get_or_insert_with(|| mut_row_from_types(ret_fts));
                mr.set_datums(&datum_row);
                let row = mr.to_row();
                if let Some(ref tc) = tc {
                    let (matched, _) =
                        eval_bool_with_type_ctx(eval_ctx, &eval_state, tc, &self.conditions, row)?;
                    if !matched {
                        return Ok(());
                    }
                }
                out_chk.append_row(row);
                return Ok(());
            }
            if !has_conditions {
                self.cd
                    .decode_to_chunk(value, 0, Some(&handle), &mut out_chk)?;
            } else {
                let scratch = scratch_chk
                    .get_or_insert_with(|| chunk::new(&self.ret_field_types, init_cap, init_cap));
                self.cd.decode_to_chunk(value, 0, Some(&handle), scratch)?;
                if scratch.num_rows() >= FILTER_BATCH_SIZE {
                    flush_filtered_chunk(
                        eval_ctx,
                        &eval_state,
                        tc.as_ref().expect("tc present when has_conditions"),
                        &mut rpn,
                        self.enable_vectorized_expression,
                        &self.conditions,
                        scratch,
                        &mut selected,
                        &mut out_chk,
                    )?;
                }
            }
            Ok(())
        };
        visit(&mut push_entry)?;

        if let Some(ref mut scratch) = scratch_chk {
            flush_filtered_chunk(
                eval_ctx,
                &eval_state,
                tc.as_ref().expect("tc present when scratch_chk used"),
                &mut rpn,
                self.enable_vectorized_expression,
                &self.conditions,
                scratch,
                &mut selected,
                &mut out_chk,
            )?;
        }

        let total_rows = out_chk.num_rows();
        if total_rows == 0 {
            return Ok(Box::new(DefaultRowsIter::empty()));
        }

        let mut order: Vec<usize> = (0..total_rows).collect();
        if self.keep_order && self.compare_exec.need_extra_sorting && total_rows > 1 {
            let stmt_ctx = &self.stmt_ctx;
            let ce = &self.compare_exec;
            let ret_types = &self.ret_field_types;
            fallible_merge_sort(&mut order, &mut |&a, &b| {
                ce.compare_rows(stmt_ctx, ret_types, out_chk.get_row(a), out_chk.get_row(b))
            })?;
        }
        let is_identity_order = order.iter().enumerate().all(|(i, &idx)| i == idx);
        if is_identity_order {
            order = Vec::new();
        }
        Ok(Box::new(SortedChunkRowsIter {
            chk: out_chk,
            order,
            is_identity_order,
            total_rows,
            pos: 0,
            ret_field_types: Arc::clone(&self.ret_field_types),
            ret_field_types_val: Vec::new(),
            datum_row: Vec::new(),
        }))
    }

    // glue: direct Chunk decode/sort over KV ranges (#658 Item 3, rs-native-opt)
    fn get_mem_chunk_iter(
        &mut self,
        eval_ctx: &dyn EvalContext,
    ) -> Result<Box<dyn MemRowsIter + Send>, Error> {
        let cache = self.cache_table.as_ref().map(Arc::clone);
        let kv_ranges = self.kv_ranges.clone();
        let desc = self.compare_exec.desc;
        self.collect_mem_chunk_with(eval_ctx, None, |push_entry| {
            iter_cache_kv_ranges(cache.as_ref(), &kv_ranges, desc, push_entry)
        })
    }

    // glue: direct Chunk decode/sort over pre-resolved cache indices (#658 Item 3, rs-native-opt)
    fn get_mem_chunk_iter_from_indices(
        &mut self,
        eval_ctx: &dyn EvalContext,
        indices: &[usize],
    ) -> Result<Box<dyn MemRowsIter + Send>, Error> {
        let cache = self.cache_table.as_ref().map(Arc::clone);
        self.collect_mem_chunk_with(eval_ctx, Some(indices.len()), |push_entry| {
            if let Some(cache) = cache {
                for &idx in indices {
                    let Some((key, value)) = cache.entry_at(idx) else {
                        continue;
                    };
                    debug_assert!(!value.is_empty(), "pre-filtered indices exclude tombstones");
                    push_entry(key, value)?;
                }
            }
            Ok(())
        })
    }

    // glue: shared decode/filter/sort body for get_mem_rows and get_mem_rows_from_indices
    fn collect_mem_rows_with<F>(
        &mut self,
        eval_ctx: &dyn EvalContext,
        visit: F,
    ) -> Result<Vec<Vec<Datum>>, Error>
    where
        F: FnOnce(&mut dyn FnMut(&[u8], &[u8]) -> Result<(), Error>) -> Result<(), Error>,
    {
        let mut mutable_row = mut_row_from_types(self.ensure_ret_field_types_val());
        let eval_state = EvalState::new();
        let tc = (!self.conditions.is_empty()).then(|| eval_ctx.type_ctx_ref());
        let mut push_entry = |key: &[u8], value: &[u8]| -> Result<(), Error> {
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
        };
        visit(&mut push_entry)?;

        if self.keep_order && self.compare_exec.need_extra_sorting {
            let stmt_ctx = &self.stmt_ctx;
            let ce = &self.compare_exec;
            fallible_merge_sort(&mut self.added_rows, &mut |a, b| ce.compare(stmt_ctx, a, b))?;
        }
        Ok(std::mem::take(&mut self.added_rows))
    }

    // glue: decode & filter pre-resolved cache indices for keep_order && need_extra_sorting
    fn get_mem_rows_from_indices(
        &mut self,
        eval_ctx: &dyn EvalContext,
        indices: &[usize],
    ) -> Result<Vec<Vec<Datum>>, Error> {
        let cache = self.cache_table.as_ref().map(Arc::clone);
        self.collect_mem_rows_with(eval_ctx, |push_entry| {
            if let Some(cache) = cache {
                for &idx in indices {
                    let Some((key, value)) = cache.entry_at(idx) else {
                        continue;
                    };
                    debug_assert!(!value.is_empty(), "pre-filtered indices exclude tombstones");
                    push_entry(key, value)?;
                }
            }
            Ok(())
        })
    }

    // go: memTableReader.getMemRows L1 [M-GOCTX]
    pub fn get_mem_rows(&mut self, eval_ctx: &dyn EvalContext) -> Result<Vec<Vec<Datum>>, Error> {
        let cache = self.cache_table.as_ref().map(Arc::clone);
        let kv_ranges = self.kv_ranges.clone();
        let desc = self.compare_exec.desc;
        self.collect_mem_rows_with(eval_ctx, |push_entry| {
            iter_cache_kv_ranges(cache.as_ref(), &kv_ranges, desc, push_entry)
        })
    }

    // go: memTableReader.decodeRecordKeyValue L1
    pub fn decode_record_key_value(
        &mut self,
        key: &[u8],
        value: &[u8],
        result_rows: &mut [Datum],
    ) -> Result<(), Error> {
        let handle = decode_row_key(key)?;
        self.decode_row_data(&handle, value, result_rows)
    }

    // go: memTableReader.decodeRowData L1
    pub fn decode_row_data(
        &mut self,
        handle: &Handle,
        value: &[u8],
        result_rows: &mut [Datum],
    ) -> Result<(), Error> {
        let values = self.get_row_data(handle, value)?;
        self.ensure_old_fmt();
        let offsets = &self.old_fmt.as_ref().expect("initialized above").offsets;
        for (i, col) in self.columns.iter().enumerate() {
            let mut datum = Datum::default();
            decode_column_value_with_datum(
                &values[offsets[i]],
                &col.field_type,
                Some(&self.loc),
                &mut datum,
            )?;
            result_rows[i] = datum;
        }
        Ok(())
    }

    // go: memTableReader.getRowData L1
    pub fn get_row_data(&mut self, handle: &Handle, value: &[u8]) -> Result<Vec<Vec<u8>>, Error> {
        self.ensure_old_fmt();
        let old = self.old_fmt.as_ref().expect("initialized above");
        if is_new_format(value) {
            return old
                .rd
                .decode_to_bytes(&old.col_ids, Some(handle), value, &[]);
        }
        let cut = cut_row_new(value, &old.col_ids)?;
        let mut values: Vec<Vec<u8>> = if cut.is_empty() {
            vec![Vec::new(); old.col_ids.len()]
        } else {
            cut.into_iter().map(|s| s.to_vec()).collect()
        };
        for col in &self.columns {
            let id = col.id;
            let offset = old.col_ids[&id];
            if self.table.is_common_handle {
                for (i, &col_id) in old.pk_col_ids.iter().enumerate() {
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
            if has_col_val(&values, &old.col_ids, id) {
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
    kv_iter: TableCacheIter,
    /// Lazily allocated scratch chunk for multi-row batch predicate filtering or legacy `next()`.
    /// Remains `None` for predicate-free `next_batch` and 1-row direct-into-`req` lookups (#1415).
    chk: Option<Chunk>,
    datum_row: Vec<Datum>,
    eval_state: EvalState,
    selected: Vec<bool>,
    rpn: RpnState,
    /// Tracks whether the direct-into-`req` single-row probe has already run on this iterator.
    tried_single_row_direct: bool,
    reader: MemTableReader,
}

// glue: batch filter flush helper for MemRowsIterForTable::next_batch (D16.1 Item 3, Option B)
#[allow(clippy::too_many_arguments)]
fn flush_filtered_chunk(
    eval_ctx: &dyn EvalContext,
    eval_state: &EvalState,
    tc: &tidb_types::context::Context,
    rpn: &mut RpnState,
    enable_vec: bool,
    conditions: &[ExprRef],
    chk: &mut Chunk,
    selected: &mut Vec<bool>,
    req: &mut Chunk,
) -> Result<(), Error> {
    let n = chk.num_rows();
    if n == 0 {
        return Ok(());
    }
    if conditions.len() == 1 {
        let sel_buf = std::mem::take(selected);
        let sel = vectorized_filter(
            eval_ctx, eval_state, rpn, enable_vec, conditions, chk, sel_buf,
        )?;
        for (i, &keep) in sel.iter().enumerate() {
            if keep {
                req.append_row(chk.get_row(i));
            }
        }
        *selected = sel;
    } else {
        // Multi-conjunct (>1): evaluate row-by-row via `eval_bool_with_type_ctx` so first-error
        // identity, NULL short-circuiting, warning count before error, and warning ordering stay
        // 100% identical to Go `memTableReader` in both `vec=1` and `vec=0`.
        // TODO(#1370): once Go TiDB is fully retired and row-major parity with Go `memTableReader`
        // is no longer required, switch multi-conjunct predicates to vectorized batch filtering.
        for i in 0..n {
            let row = chk.get_row(i);
            let (matched, _) = eval_bool_with_type_ctx(eval_ctx, eval_state, tc, conditions, row)?;
            if matched {
                req.append_row(row);
            }
        }
    }
    chk.reset();
    Ok(())
}

impl MemRowsIter for MemRowsIterForTable {
    // go: memRowsIterForTable.Next L2 (streams directly from ImmutableKvCache via TableCacheIter + vectorized chunk filter)
    fn next(&mut self, eval_ctx: &dyn EvalContext) -> Result<Option<Vec<Datum>>, Error> {
        let has_conditions = !self.reader.conditions.is_empty();
        while let Some((key, value)) = self.kv_iter.next_entry() {
            let handle = decode_row_key(key)?;
            if !is_new_format(value) {
                let mut row = vec![Datum::default(); self.reader.columns.len()];
                self.reader.decode_row_data(&handle, value, &mut row)?;
                if has_conditions {
                    let mut mr = mut_row_from_types(self.reader.ensure_ret_field_types_val());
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
            let chk = self
                .chk
                .get_or_insert_with(|| chunk::new(&self.reader.ret_field_types, 1, 1));
            chk.reset();
            self.reader
                .cd
                .decode_to_chunk(value, 0, Some(&handle), chk)?;
            let row = chk.get_row(0);
            if has_conditions {
                let (matched, _) =
                    eval_bool(eval_ctx, &self.eval_state, &self.reader.conditions, row)?;
                if !matched {
                    continue;
                }
            }
            let ret_fts = self.reader.ensure_ret_field_types_val();
            if self.datum_row.len() != ret_fts.len() {
                self.datum_row.resize(ret_fts.len(), Datum::default());
            }
            let out = row.get_datum_row_with_buffer(ret_fts, &mut self.datum_row);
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
        let mut old_fmt_mr: Option<MutRow> = None;
        if self.reader.conditions.is_empty() {
            // Predicate-free fast path: decode new-format rows directly into `req` with zero
            // scratch chunk allocation.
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
                    let ret_fts = self.reader.ensure_ret_field_types_val();
                    let mr = old_fmt_mr.get_or_insert_with(|| mut_row_from_types(ret_fts));
                    mr.set_datums(&self.datum_row);
                    req.append_row(mr.to_row());
                    continue;
                }
                self.reader
                    .cd
                    .decode_to_chunk(value, 0, Some(&handle), req)?;
            }
            return Ok(true);
        }

        let tc = eval_ctx.type_ctx_ref();

        // Single-row direct-into-`req` fast path (#1415): when `req` is empty and we are either
        // probing the first candidate row or know exactly 1 candidate remains, decode directly
        // into `req` and filter in place. For 1-row point lookups on wide tables (e.g. 147 cols),
        // this eliminates both scratch chunk allocation and the 147-column `append_row` copy.
        if req.num_rows() == 0
            && batch_size > 0
            && (!self.tried_single_row_direct || self.kv_iter.remaining_exact() == Some(1))
        {
            self.tried_single_row_direct = true;
            let Some((key, value)) = self.kv_iter.next_entry() else {
                return Ok(true);
            };
            let handle = decode_row_key(key)?;
            if !is_new_format(value) {
                if self.datum_row.len() != self.reader.columns.len() {
                    self.datum_row
                        .resize(self.reader.columns.len(), Datum::default());
                }
                self.reader
                    .decode_row_data(&handle, value, &mut self.datum_row)?;
                let ret_fts = self.reader.ensure_ret_field_types_val();
                let mr = old_fmt_mr.get_or_insert_with(|| mut_row_from_types(ret_fts));
                mr.set_datums(&self.datum_row);
                let row = mr.to_row();
                let (matched, _) = eval_bool_with_type_ctx(
                    eval_ctx,
                    &self.eval_state,
                    &tc,
                    &self.reader.conditions,
                    row,
                )?;
                if matched {
                    req.append_row(row);
                }
            } else {
                self.reader
                    .cd
                    .decode_to_chunk(value, 0, Some(&handle), req)?;
                let matched = if self.reader.conditions.len() == 1 {
                    let sel_buf = std::mem::take(&mut self.selected);
                    let sel = vectorized_filter(
                        eval_ctx,
                        &self.eval_state,
                        &mut self.rpn,
                        self.reader.enable_vectorized_expression,
                        &self.reader.conditions,
                        req,
                        sel_buf,
                    )?;
                    let keep = sel.first().copied().unwrap_or(false);
                    self.selected = sel;
                    keep
                } else {
                    let (keep, _) = eval_bool_with_type_ctx(
                        eval_ctx,
                        &self.eval_state,
                        &tc,
                        &self.reader.conditions,
                        req.get_row(0),
                    )?;
                    keep
                };
                if !matched {
                    req.reset();
                }
            }
            if self.kv_iter.remaining_exact() == Some(0) || req.num_rows() >= batch_size {
                return Ok(true);
            }
        }

        // Multi-row batch-decode into lazily allocated, right-sized `self.chk` and filter via
        // `flush_filtered_chunk` (`vectorized_filter` for single conjunct, row-major
        // `eval_bool_with_type_ctx` for >1 conjuncts), so even 100% pass rate never overflows
        // `req` and old-format rows interleave in exact scan order (D16.1 Item 3 / #1415).
        let mut eof = false;
        while req.num_rows() < batch_size && !eof {
            let target = batch_size
                .saturating_sub(req.num_rows())
                .min(FILTER_BATCH_SIZE);
            if let Some(ref mut chk) = self.chk {
                chk.reset();
            }
            while self.chk.as_ref().map_or(0, Chunk::num_rows) < target {
                let remaining_before = self.kv_iter.remaining_exact();
                let Some((key, value)) = self.kv_iter.next_entry() else {
                    eof = true;
                    break;
                };
                let handle = decode_row_key(key)?;
                if !is_new_format(value) {
                    if let Some(ref mut chk) = self.chk {
                        flush_filtered_chunk(
                            eval_ctx,
                            &self.eval_state,
                            &tc,
                            &mut self.rpn,
                            self.reader.enable_vectorized_expression,
                            &self.reader.conditions,
                            chk,
                            &mut self.selected,
                            req,
                        )?;
                    }
                    if self.datum_row.len() != self.reader.columns.len() {
                        self.datum_row
                            .resize(self.reader.columns.len(), Datum::default());
                    }
                    self.reader
                        .decode_row_data(&handle, value, &mut self.datum_row)?;
                    let ret_fts = self.reader.ensure_ret_field_types_val();
                    let mr = old_fmt_mr.get_or_insert_with(|| mut_row_from_types(ret_fts));
                    mr.set_datums(&self.datum_row);
                    let row = mr.to_row();
                    let (matched, _) = eval_bool_with_type_ctx(
                        eval_ctx,
                        &self.eval_state,
                        &tc,
                        &self.reader.conditions,
                        row,
                    )?;
                    if matched {
                        req.append_row(row);
                    }
                    break;
                }
                let chk = self.chk.get_or_insert_with(|| {
                    // Size scratch chunk to known remaining candidate count (including current row)
                    // capped by `FILTER_BATCH_SIZE`, avoiding a 1024-row allocation for small lookups.
                    let cap = match remaining_before {
                        Some(rem) => rem.clamp(1, FILTER_BATCH_SIZE),
                        None => FILTER_BATCH_SIZE,
                    };
                    chunk::new(&self.reader.ret_field_types, cap, cap)
                });
                self.reader
                    .cd
                    .decode_to_chunk(value, 0, Some(&handle), chk)?;
            }
            if let Some(ref mut chk) = self.chk {
                flush_filtered_chunk(
                    eval_ctx,
                    &self.eval_state,
                    &tc,
                    &mut self.rpn,
                    self.reader.enable_vectorized_expression,
                    &self.reader.conditions,
                    chk,
                    &mut self.selected,
                    req,
                )?;
            }
        }
        Ok(true)
    }

    // go: memRowsIterForTable.Close L1
    fn close(&mut self) {
        self.kv_iter.close();
    }
}

/// In-memory index-lookup reader over a cached table's [`ImmutableKvCache`] (`mem_reader.go:692`).
pub struct MemIndexLookUpReader {
    expr_ctx: ExprContextRef,
    stmt_ctx: Arc<StatementContext>,
    loc: Arc<Location>,
    columns: tidb_model::ColInfos,
    table: TableRef,
    conditions: Vec<ExprRef>,
    ret_field_types: RetFieldTypes,
    row_decoder_meta: Option<Arc<ChunkDecoderMeta>>,
    /// Lazily populated only when `row_decoder_meta` is absent or fails schema identity validation
    /// (`#658` Item 3, `rs-native-opt`), avoiding a wide-table `Schema` clone per query.
    schema: Option<Schema>,
    idx_reader: MemIndexReader,
    grouped_kv_ranges: Vec<KvRangesWithPhysicalTblID>,
    cache_table: Option<Arc<ImmutableKvCache>>,
    keep_order: bool,
    compare_exec: CompareExec,
    enable_vectorized_expression: bool,
}

// go: buildMemIndexLookUpReader L2 (read-only ImmutableKvCache reader; tracing region handled by caller UnionScanExec)
pub(crate) fn build_mem_index_look_up_reader(
    us: &UnionScanExec,
    idx_lookup: &IndexLookUpExecutor,
) -> MemIndexLookUpReader {
    let table = Arc::clone(idx_lookup.table.as_ref().expect("IndexLookUp table"));
    let idx_cols_len = idx_lookup.index.columns.as_deref().map_or(0, |c| c.len());
    let ret_field_types = Arc::clone(us.base.base.meta.ret_field_types_arc());
    let row_decoder_meta = us
        .row_decoder_meta
        .as_ref()
        .filter(|m| chunk_decoder_meta_matches(m, table.meta(), ret_field_types.len()))
        .cloned();
    let schema = if row_decoder_meta.is_some() {
        None
    } else {
        Some(us.schema())
    };
    // Note: Go leaves memIdxReader.desc = false (zero value of compareExec) so handles are read
    // in ascending index order and then tblKVRanges is reversed when m.desc is true.
    // `mem_idx_reader` only runs `get_mem_rows_handle()`, so `ret_field_types_val` stays empty (#1415).
    let mem_idx_reader = MemIndexReader {
        stmt_ctx: Arc::clone(&us.stmt_ctx),
        loc: Arc::clone(&us.loc),
        index: Arc::clone(&idx_lookup.index),
        table: Arc::clone(table.meta()),
        kv_ranges: Vec::new(),
        conditions: Vec::new(),
        added_rows: Vec::new(),
        ret_field_types_val: Vec::new(),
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
        row_decoder_meta,
        schema,
        idx_reader: mem_idx_reader,
        grouped_kv_ranges: idx_lookup.grouped_kv_ranges.clone(),
        cache_table: us.cache_table.as_ref().map(Arc::clone),
        keep_order: idx_lookup.keep_order,
        compare_exec: us.compare_exec.clone(),
        enable_vectorized_expression: us.enable_vectorized_expression,
    }
}

/// Encoded key span inside a flat batch buffer, paired with its original handle index so
/// sorted batch lookup can scatter hits back into original index order (`D16.1 Item 2`).
#[derive(Clone, Copy)]
struct EncodedKeySpan {
    start: u32,
    end: u32,
    orig_idx: usize,
}

// glue: encode a single row record key into `buf` without per-handle heap allocation (D16.1 Item 2)
#[inline]
fn append_encoded_row_key(buf: &mut Vec<u8>, tid: &mut i64, handle: &Handle) {
    let inner = match handle {
        Handle::Partition(ph) => {
            *tid = ph.partition_id;
            ph.handle.as_ref()
        }
        other => other,
    };
    append_table_record_prefix(buf, *tid);
    match inner {
        Handle::Int(ih) => encode_int(buf, ih.0),
        Handle::Common(ch) => buf.extend_from_slice(ch.encoded()),
        Handle::Partition(ph) => {
            // Defensive fallback for nested PartitionHandle (should never occur).
            buf.extend_from_slice(&ph.handle.encoded());
        }
    }
}

impl MemIndexLookUpReader {
    // go: memIndexLookUpReader.getMemRowsIter L1 [M-GOCTX]
    pub fn get_mem_rows_iter(
        mut self,
        eval_ctx: &dyn EvalContext,
    ) -> Result<Box<dyn MemRowsIter + Send>, Error> {
        let mut kv_ranges_per_part: Vec<(i64, Vec<KeyRange>)> = Vec::new();
        if !self.grouped_kv_ranges.is_empty() {
            for pr in std::mem::take(&mut self.grouped_kv_ranges) {
                kv_ranges_per_part.push((pr.physical_table_id, pr.key_ranges));
            }
        } else {
            kv_ranges_per_part.push((
                get_physical_table_id(self.table.as_ref()),
                std::mem::take(&mut self.idx_reader.kv_ranges),
            ));
        }

        // Encode all handle record keys into one contiguous buffer (zero per-handle heap allocs),
        // sort spans by key bytes, resolve via divide-and-conquer batch lookup, and scatter hits
        // back to original index order regardless of `keep_order` (D16.1 Item 2, rs-native-opt).
        let mut key_buf: Vec<u8> = Vec::new();
        let mut spans: Vec<EncodedKeySpan> = Vec::new();
        for (phys_tid, ranges) in kv_ranges_per_part {
            self.idx_reader.kv_ranges = ranges;
            let handles = self.idx_reader.get_mem_rows_handle()?;
            if handles.is_empty() {
                continue;
            }
            // Reserve 19 bytes/handle (1 't' + 8 tid + 2 "_r" + 8 IntHandle) to avoid reallocs.
            key_buf.reserve(handles.len() * 19);
            spans.reserve(handles.len());
            let mut tid = phys_tid;
            for handle in &handles {
                let start = u32::try_from(key_buf.len())
                    .map_err(|_| tidb_base::errors::new("cached lookup key buffer u32 overflow"))?;
                append_encoded_row_key(&mut key_buf, &mut tid, handle);
                let end = u32::try_from(key_buf.len())
                    .map_err(|_| tidb_base::errors::new("cached lookup key buffer u32 overflow"))?;
                let orig_idx = spans.len();
                spans.push(EncodedKeySpan {
                    start,
                    end,
                    orig_idx,
                });
            }
        }
        let num_handles = spans.len();
        if num_handles == 0 {
            return Ok(Box::new(DefaultRowsIter::empty()));
        }
        let Some(cache) = self.cache_table.as_ref() else {
            return Ok(Box::new(DefaultRowsIter::empty()));
        };

        spans.sort_unstable_by(|a, b| {
            key_buf[a.start as usize..a.end as usize]
                .cmp(&key_buf[b.start as usize..b.end as usize])
        });
        let mut sorted_hits: Vec<Option<usize>> = vec![None; num_handles];
        cache.lookup_sorted_exact_by(
            num_handles,
            &|i| {
                let sp = spans[i];
                &key_buf[sp.start as usize..sp.end as usize]
            },
            0,
            cache.len(),
            &mut sorted_hits,
        );

        // Scatter hits back into original index order (preserving duplicates & skipping tombstones).
        let mut ordered: Vec<Option<usize>> = vec![None; num_handles];
        for (sp, hit) in spans.iter().zip(sorted_hits) {
            if let Some(idx) = hit
                && let Some((_, val)) = cache.entry_at(idx)
                && !val.is_empty()
            {
                ordered[sp.orig_idx] = Some(idx);
            }
        }
        let mut cache_indices = Vec::with_capacity(num_handles);
        if self.compare_exec.desc {
            for idx in ordered.into_iter().rev().flatten() {
                cache_indices.push(idx);
            }
        } else {
            for idx in ordered.into_iter().flatten() {
                cache_indices.push(idx);
            }
        }
        if cache_indices.is_empty() {
            return Ok(Box::new(DefaultRowsIter::empty()));
        }

        let tbl_meta = Arc::clone(self.table.meta());
        let fallback_schema = self.schema;
        let cd = new_mem_row_decoder_with_meta(
            &self.expr_ctx,
            Arc::clone(&self.loc),
            || Cow::Owned(fallback_schema.expect("schema populated when row_decoder_meta absent")),
            &tbl_meta,
            self.ret_field_types.len(),
            self.row_decoder_meta,
        );
        let mem_tbl_reader = MemTableReader {
            expr_ctx: self.expr_ctx,
            stmt_ctx: Arc::clone(&self.stmt_ctx),
            loc: Arc::clone(&self.loc),
            table: tbl_meta,
            columns: self.columns,
            kv_ranges: Vec::new(),
            conditions: self.conditions,
            added_rows: Vec::new(),
            ret_field_types: self.ret_field_types,
            ret_field_types_val: Vec::new(),
            old_fmt: None,
            cd,
            cache_table: self.cache_table,
            keep_order: self.keep_order,
            compare_exec: self.compare_exec,
            enable_vectorized_expression: self.enable_vectorized_expression,
        };
        mem_tbl_reader.get_mem_rows_iter_from_indices(eval_ctx, cache_indices)
    }

    // go: memIndexLookUpReader.getMemRowsHandle L1
    pub fn get_mem_rows_handle(&self) -> Result<Vec<Handle>, Error> {
        Err(tidb_base::errors::new(
            "getMemRowsHandle has not been implemented for memIndexLookUpReader",
        ))
    }
}
