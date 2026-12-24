//! go-file: pkg/executor/join/row_table_builder.go
//!
//! Partitioned row-table builder for Hash Join v2 (block D12.6, S1; restore-round methods land in
//! S5; spec `specs/D12.6-hash-join/v2-spec.md` §4.1–§4.5).
//!
//! Hot-path zero-`Arc`-contention invariants (§4.5.2):
//! - Borrows `&TypeContext` via `EvalContext::type_ctx_ref()`, `&JoinTableMeta`, and `&[FieldType]`.
//! - Owns worker-private scratch buffers (`serialized_key_vector_buffer`, `part_idx_vector`,
//!   `sel_rows`, `hash_value`, `filter_vector`, `null_key_vector`) reused across chunks.
//! - Uses a worker-local `TrackedAlloc::new_account()` handle for segment allocations.

use std::hash::Hasher as _;

use tidb_base::Error;
use tidb_base::gostd::fnv;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::row::Row;
use tidb_codec::codec::serialize_keys;
use tidb_expression::ExprRef;
use tidb_expression::chunk_executor::vectorized_filter;
use tidb_expression::context::EvalContext;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_memory::TrackedAlloc;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::types::FieldType;
use tidb_types::context::Context as TypeContext;

use super::hash_join_v2_core::{
    HashTableContext, finalize_current_seg_in, generate_partition_index,
    get_current_row_segment_in, rehash,
};
use super::join_row_table::{
    FAKE_ADDR_PLACE_HOLDER, MAX_ROW_TABLE_SEGMENT_BYTE_SIZE, MAX_ROW_TABLE_SEGMENT_SIZE, RowTable,
    RowTableSegment, SIZE_OF_LENGTH_FIELD, SIZE_OF_NEXT_PTR,
};
use super::join_table_meta::JoinTableMeta;

/// Worker-private builder converting build-side chunks into partitioned [`RowTableSegment`]s.
pub struct RowTableBuilder {
    pub build_key_index: Vec<usize>,
    pub build_key_types: Vec<FieldType>,
    pub has_nullable_key: bool,
    pub has_filter: bool,
    pub keep_filtered_rows: bool,

    pub serialized_key_vector_buffer: Vec<Vec<u8>>,
    pub part_idx_vector: Vec<usize>,
    pub sel_rows: Vec<usize>,
    pub used_rows: Vec<usize>,
    pub hash_value: Vec<u64>,
    pub first_seg_row_size_hint: usize,
    /// Indexed by physical row index (matching `vectorized_filter` output).
    pub filter_vector: Vec<bool>,
    /// Indexed by physical row index (`true` if any key column is NULL).
    pub null_key_vector: Vec<bool>,

    pub row_number_in_current_row_table_seg: Vec<usize>,
    /// Maximum rows per segment (defaults to [`MAX_ROW_TABLE_SEGMENT_SIZE`]; overridable in tests).
    pub max_row_table_segment_size: usize,
    /// Lazily initialized rehash scratch buffer for restore rounds (Go `rehashBuf`).
    rehash_buf: Option<[u8; 8]>,
}

/// Creates a worker-private [`RowTableBuilder`].
// go: createRowTableBuilder L1
pub fn create_row_table_builder(
    build_key_index: Vec<usize>,
    build_key_types: Vec<FieldType>,
    partition_number: usize,
    has_nullable_key: bool,
    has_filter: bool,
    keep_filtered_rows: bool,
) -> RowTableBuilder {
    RowTableBuilder {
        build_key_index,
        build_key_types,
        has_nullable_key,
        has_filter,
        keep_filtered_rows,
        serialized_key_vector_buffer: Vec::new(),
        part_idx_vector: Vec::new(),
        sel_rows: Vec::new(),
        used_rows: Vec::new(),
        hash_value: Vec::new(),
        first_seg_row_size_hint: 1,
        filter_vector: Vec::new(),
        null_key_vector: Vec::new(),
        row_number_in_current_row_table_seg: vec![0; partition_number],
        max_row_table_segment_size: MAX_ROW_TABLE_SEGMENT_SIZE,
        rehash_buf: None,
    }
}

/// Resizes `s` to `new_size` preserving capacity when `s.capacity() >= new_size`.
// go: resizeSlice L1
#[inline]
pub(crate) fn resize_slice<T: Copy + Default>(s: &mut Vec<T>, new_size: usize) {
    s.resize(new_size, T::default());
}

impl RowTableBuilder {
    /// Computes FNV-1 64-bit hashes and high-bit partition indices for every logical row in the
    /// current chunk, distributing invalid-key / filtered rows round-robin across partitions.
    // go: rowTableBuilder.initHashValueAndPartIndexForOneChunk L1
    pub fn init_hash_value_and_part_index_for_one_chunk(
        &mut self,
        partition_mask_offset: u32,
        partition_number: usize,
    ) {
        debug_assert!(partition_number > 0, "partition_number must be > 0");
        let mut h = fnv::new64();
        let mut fake_part_index: u64 = 0;
        let part_num_u64 = partition_number as u64;
        for (logical_row_index, &physical_row_index) in self.used_rows.iter().enumerate() {
            let filtered_out = self.has_filter && !self.filter_vector[physical_row_index];
            let null_key = self.has_nullable_key && self.null_key_vector[physical_row_index];
            if filtered_out || null_key {
                self.hash_value[logical_row_index] = fake_part_index;
                self.part_idx_vector[logical_row_index] = fake_part_index as usize;
                fake_part_index = (fake_part_index + 1) % part_num_u64;
                continue;
            }
            h.write(&self.serialized_key_vector_buffer[logical_row_index]);
            let hash = h.sum64();
            self.hash_value[logical_row_index] = hash;
            // In Go, `hash >> 64 == 0` when partitionNumber == 1 (`partitionMaskOffset == 64`).
            self.part_idx_vector[logical_row_index] = if partition_mask_offset >= 64 {
                0
            } else {
                (hash >> partition_mask_offset) as usize
            };
            h.reset();
        }
    }

    /// Processes a single build-side chunk: optional filter, key serialization, FNV-1 hashing,
    /// partitioning, and row encoding into `ht_ctx`'s worker slot `worker_id`.
    // go: rowTableBuilder.processOneChunk L2 (explicit Core params per Rule 14; zero Arc clones via &TypeContext and worker-local TrackedAlloc; failpoints not ported)
    #[allow(clippy::too_many_arguments)]
    pub fn process_one_chunk(
        &mut self,
        chk: &mut Chunk,
        type_ctx: &TypeContext,
        eval_ctx: &dyn EvalContext,
        eval_state: &EvalState,
        rpn: &mut RpnState,
        enable_vectorized_expression: bool,
        build_filter: &[ExprRef],
        meta: &JoinTableMeta,
        partition_mask_offset: u32,
        partition_number: usize,
        ht_ctx: &mut HashTableContext,
        worker_id: usize,
        worker_alloc: &TrackedAlloc,
        killer: &SqlKiller,
    ) -> Result<(), Error> {
        self.process_one_chunk_in(
            chk,
            type_ctx,
            eval_ctx,
            eval_state,
            rpn,
            enable_vectorized_expression,
            build_filter,
            meta,
            partition_mask_offset,
            partition_number,
            &mut ht_ctx.row_tables[worker_id],
            worker_alloc,
            killer,
        )
    }

    /// Worker-local variant of [`Self::process_one_chunk`] writing directly into `worker_tables`
    /// so `N` build workers run concurrently with zero cross-worker lock contention (§4.5.2).
    // glue: concurrent Phase-1 worker entry point delegating to append_to_row_table_in
    #[allow(clippy::too_many_arguments)]
    pub fn process_one_chunk_in(
        &mut self,
        chk: &mut Chunk,
        type_ctx: &TypeContext,
        eval_ctx: &dyn EvalContext,
        eval_state: &EvalState,
        rpn: &mut RpnState,
        enable_vectorized_expression: bool,
        build_filter: &[ExprRef],
        meta: &JoinTableMeta,
        partition_mask_offset: u32,
        partition_number: usize,
        worker_tables: &mut [Option<RowTable>],
        worker_alloc: &TrackedAlloc,
        killer: &SqlKiller,
    ) -> Result<(), Error> {
        self.reset_buffer(chk);
        let hint = ((self.used_rows.len() as f64) / (partition_number as f64) * 1.2) as usize;
        self.first_seg_row_size_hint = hint.max(1);

        if self.has_filter {
            self.filter_vector = vectorized_filter(
                eval_ctx,
                eval_state,
                rpn,
                enable_vectorized_expression,
                build_filter,
                chk,
                std::mem::take(&mut self.filter_vector),
            )?;
        }
        killer.handle_signal()?;

        // 1. Serialize join keys
        let filter_opt = self.has_filter.then_some(self.filter_vector.as_slice());
        for (index, &col_idx) in self.build_key_index.iter().enumerate() {
            let null_opt = self
                .has_nullable_key
                .then_some(self.null_key_vector.as_mut_slice());
            serialize_keys(
                type_ctx,
                chk,
                &self.build_key_types[index],
                col_idx,
                &self.used_rows,
                filter_opt,
                null_opt,
                meta.serialize_modes[index],
                &mut self.serialized_key_vector_buffer,
            )?;
        }
        killer.handle_signal()?;

        self.init_hash_value_and_part_index_for_one_chunk(partition_mask_offset, partition_number);

        // 2. Encode rows into partitioned row-table segments
        self.append_to_row_table_in(chk, meta, worker_tables, worker_alloc, killer)?;
        worker_alloc.flush();
        worker_alloc.tracker().checkpoint()
    }

    /// Resets per-chunk scratch buffers to match `chk`'s logical and physical row counts.
    // go: rowTableBuilder.ResetBuffer L1
    pub fn reset_buffer(&mut self, chk: &Chunk) {
        let logical_rows = chk.num_rows();
        let physical_rows = if chk.num_cols() > 0 {
            chk.column(0).rows()
        } else {
            logical_rows
        };

        if let Some(sel) = chk.sel() {
            self.used_rows.clear();
            self.used_rows.extend_from_slice(sel);
        } else {
            resize_slice(&mut self.sel_rows, logical_rows);
            for (i, slot) in self.sel_rows.iter_mut().enumerate() {
                *slot = i;
            }
            self.used_rows.clear();
            self.used_rows.extend_from_slice(&self.sel_rows);
        }

        resize_slice(&mut self.part_idx_vector, logical_rows);
        resize_slice(&mut self.hash_value, logical_rows);
        if self.has_filter {
            resize_slice(&mut self.filter_vector, physical_rows);
        }
        if self.has_nullable_key {
            resize_slice(&mut self.null_key_vector, physical_rows);
            self.null_key_vector.fill(false);
        }

        if self.serialized_key_vector_buffer.len() >= logical_rows {
            self.serialized_key_vector_buffer.truncate(logical_rows);
            for buf in &mut self.serialized_key_vector_buffer {
                buf.clear();
            }
        } else {
            for buf in &mut self.serialized_key_vector_buffer {
                buf.clear();
            }
            self.serialized_key_vector_buffer
                .resize_with(logical_rows, Vec::new);
        }
    }

    /// Finalizes all non-empty open segments for `worker_id` across every partition.
    // go: rowTableBuilder.appendRemainingRowLocations L1
    pub fn append_remaining_row_locations(
        &mut self,
        worker_id: usize,
        ht_ctx: &mut HashTableContext,
        need_used_flag: bool,
    ) {
        let _ = self
            .append_remaining_row_locations_in(&mut ht_ctx.row_tables[worker_id], need_used_flag);
    }

    /// Lazily initializes rehash scratch state for restore rounds (Go `rowTableBuilder.initRehashUtil`).
    // go: rowTableBuilder.initRehashUtil L2 (stack [u8; 8] scratch buffer; FNV-1 64-bit computed via rehash)
    pub fn init_rehash_util(&mut self) {
        if self.rehash_buf.is_none() {
            self.rehash_buf = Some([0u8; 8]);
        }
    }

    /// Re-hashes `hash_value` and computes its new partition index for a restore round
    /// (Go `rowTableBuilder.regenerateHashValueAndPartIndex`).
    // go: rowTableBuilder.regenerateHashValueAndPartIndex L1
    #[inline]
    pub fn regenerate_hash_value_and_part_index(
        &mut self,
        hash_value: u64,
        partition_mask_offset: u32,
    ) -> (u64, usize) {
        let new_hash_val = rehash(hash_value);
        let part_id = generate_partition_index(new_hash_val, partition_mask_offset);
        (new_hash_val, part_id)
    }

    /// Re-partitions one restored 3-column build chunk (`[0: UINT64 old_hash, 1: TypeBit valid_key,
    /// 2: TypeBit row_data]`) into `worker_tables`, rebuilding fresh zeroed `used` bitmaps at
    /// finalization (Go `rowTableBuilder.processOneRestoredChunk`).
    // go: rowTableBuilder.processOneRestoredChunk L2 (worker-local tables + A1 TrackedAlloc flush & checkpoint; rebuilds independent zeroed used bitmap on finalize)
    #[allow(clippy::too_many_arguments)]
    pub fn process_one_restored_chunk_in(
        &mut self,
        chk: &Chunk,
        partition_mask_offset: u32,
        partition_number: usize,
        need_used_flag: bool,
        worker_tables: &mut [Option<RowTable>],
        worker_alloc: &TrackedAlloc,
        killer: &SqlKiller,
    ) -> Result<(), Error> {
        self.init_rehash_util();
        let row_num = chk.num_rows();
        let first_seg_hint = (((row_num as f64) / (partition_number.max(1) as f64) * 1.2) as usize)
            .clamp(1, MAX_ROW_TABLE_SEGMENT_SIZE);
        let max_seg_rows = self.max_row_table_segment_size;
        let mut fake_part_index = 0u64;

        for i in 0..row_num {
            if i % 100 == 0 {
                killer.handle_signal()?;
            }
            let row = chk.get_row(i);
            let old_hash_value = row.get_uint64(0);
            let valid_join_key = row.get_bytes(1);
            let row_data = row.get_bytes(2);
            let has_valid_join_key = valid_join_key.first().copied().unwrap_or(0) != 0;

            let (new_hash_value, part_id) = if has_valid_join_key {
                self.regenerate_hash_value_and_part_index(old_hash_value, partition_mask_offset)
            } else {
                let p = fake_part_index as usize;
                let h = fake_part_index;
                fake_part_index = (fake_part_index + 1) % (partition_number as u64);
                (h, p)
            };

            if worker_tables[part_id]
                .as_ref()
                .and_then(|rt| rt.segments.last())
                .is_none_or(|seg| seg.finalized)
            {
                self.row_number_in_current_row_table_seg[part_id] = 0;
            }

            // A1 TrackedAlloc charges allocated capacity immediately (unlike Go, which only charges
            // finalized len). Sizing the first segment hint proportionally to `row_num / P` prevents
            // empty 1024-slot pre-allocations across `concurrency * P` segments from blowing tight
            // quotas on restore rounds and causing spurious `Exceed max spill round`.
            let seg = get_current_row_segment_in(
                worker_tables,
                part_id,
                true,
                first_seg_hint,
                None,
                worker_alloc,
            );
            if has_valid_join_key {
                seg.valid_join_key_pos.push(seg.hash_values.len());
            }
            seg.hash_values.push(new_hash_value);
            self.row_number_in_current_row_table_seg[part_id] += 1;
            seg.row_start_offset.push(seg.raw_data.len() as u64);
            seg.raw_data.extend_from_slice(row_data);

            if self.row_number_in_current_row_table_seg[part_id] >= max_seg_rows
                || seg.raw_data.len() >= MAX_ROW_TABLE_SEGMENT_BYTE_SIZE
            {
                finalize_current_seg_in(worker_tables, part_id, self, need_used_flag)?;
            }
        }

        // Flush open segment buffers so A1 tracks restored build-side memory promptly.
        for rt in worker_tables.iter_mut().flatten() {
            if let Some(last) = rt.segments.last_mut()
                && !last.finalized
            {
                last.flush_alloc();
            }
        }
        worker_alloc.tracker().checkpoint()
    }

    /// Worker-local variant of [`Self::append_remaining_row_locations`] propagating A1 checkpoint
    /// errors (e.g. 8175 OOM quota) back to the build worker.
    // glue: concurrent Phase-1 worker finalizer with A1 checkpoint error propagation
    pub fn append_remaining_row_locations_in(
        &mut self,
        worker_tables: &mut [Option<RowTable>],
        need_used_flag: bool,
    ) -> Result<(), Error> {
        for part_id in 0..worker_tables.len() {
            let has_open_seg = worker_tables[part_id]
                .as_ref()
                .and_then(|rt| rt.segments.last())
                .is_some_and(|seg| !seg.finalized);
            if !has_open_seg {
                self.row_number_in_current_row_table_seg[part_id] = 0;
            } else if self.row_number_in_current_row_table_seg[part_id] > 0 {
                finalize_current_seg_in(worker_tables, part_id, self, need_used_flag)?;
            }
        }
        Ok(())
    }

    /// Appends serialized key length and/or non-inlined serialized key bytes into `seg.raw_data`.
    // go: rowTableBuilder.fillSerializedKeyAndKeyLengthIfNeeded L2 (little-endian length write replacing unsafe.Slice)
    pub fn fill_serialized_key_and_key_length_if_needed(
        &self,
        row_table_meta: &JoinTableMeta,
        has_valid_key: bool,
        logical_row_index: usize,
        seg: &mut RowTableSegment,
    ) -> usize {
        let mut append_row_length = 0usize;
        // 1. fill key length if needed
        if !row_table_meta.is_join_keys_fixed_length {
            let length: u64 = if has_valid_key {
                self.serialized_key_vector_buffer[logical_row_index].len() as u64
            } else {
                0
            };
            seg.raw_data.extend_from_slice(&length.to_le_bytes());
            append_row_length += SIZE_OF_LENGTH_FIELD;
        }
        // 2. fill serialized key if needed
        if !row_table_meta.is_join_keys_inlined {
            if has_valid_key {
                let key_bytes = &self.serialized_key_vector_buffer[logical_row_index];
                seg.raw_data.extend_from_slice(key_bytes);
                append_row_length += key_bytes.len();
            } else if row_table_meta.is_join_keys_fixed_length {
                seg.raw_data
                    .extend_from_slice(&row_table_meta.fake_key_byte);
                append_row_length += row_table_meta.join_keys_length as usize;
            }
        }
        append_row_length
    }

    /// Encodes all kept rows of `chk` into `worker_id`'s partitioned [`RowTableSegment`]s.
    // go: rowTableBuilder.appendToRowTable L2 (explicit Core params, checks SqlKiller every 10 rows and on last row, no failpoints)
    pub fn append_to_row_table(
        &mut self,
        chk: &Chunk,
        row_table_meta: &JoinTableMeta,
        ht_ctx: &mut HashTableContext,
        worker_id: usize,
        worker_alloc: &TrackedAlloc,
        killer: &SqlKiller,
    ) -> Result<(), Error> {
        self.append_to_row_table_in(
            chk,
            row_table_meta,
            &mut ht_ctx.row_tables[worker_id],
            worker_alloc,
            killer,
        )
    }

    // glue: worker-local append loop backing both append_to_row_table and concurrent workers
    fn append_to_row_table_in(
        &mut self,
        chk: &Chunk,
        row_table_meta: &JoinTableMeta,
        worker_tables: &mut [Option<RowTable>],
        worker_alloc: &TrackedAlloc,
        killer: &SqlKiller,
    ) -> Result<(), Error> {
        let total_rows = self.used_rows.len();
        let raw_stride = row_table_meta.row_stride();
        let need_used_flag = row_table_meta.need_used_flag;
        let max_seg_rows = self.max_row_table_segment_size;
        assert!(
            (1..=MAX_ROW_TABLE_SEGMENT_SIZE).contains(&max_seg_rows),
            "max_row_table_segment_size ({max_seg_rows}) must be in 1..={MAX_ROW_TABLE_SEGMENT_SIZE}"
        );

        for logical_row_index in 0..total_rows {
            if logical_row_index % 10 == 0 || logical_row_index + 1 == total_rows {
                killer.handle_signal()?;
            }
            let physical_row_index = self.used_rows[logical_row_index];
            let has_valid_key = (!self.has_filter || self.filter_vector[physical_row_index])
                && (!self.has_nullable_key || !self.null_key_vector[physical_row_index]);
            if !has_valid_key && !self.keep_filtered_rows {
                continue;
            }

            let row = chk.get_row(logical_row_index);
            let part_idx = self.part_idx_vector[logical_row_index];
            let first_hint = self.first_seg_row_size_hint;
            if worker_tables[part_idx]
                .as_ref()
                .and_then(|rt| rt.segments.last())
                .is_none_or(|seg| seg.finalized)
            {
                self.row_number_in_current_row_table_seg[part_idx] = 0;
            }

            let need_seal = {
                let seg = get_current_row_segment_in(
                    worker_tables,
                    part_idx,
                    true,
                    first_hint,
                    raw_stride,
                    worker_alloc,
                );
                self.row_number_in_current_row_table_seg[part_idx] >= max_seg_rows
                    || seg.raw_data.len() >= MAX_ROW_TABLE_SEGMENT_BYTE_SIZE
            };
            if need_seal {
                finalize_current_seg_in(worker_tables, part_idx, self, need_used_flag)?;
            }

            let seg = get_current_row_segment_in(
                worker_tables,
                part_idx,
                true,
                first_hint,
                raw_stride,
                worker_alloc,
            );
            if has_valid_key {
                seg.valid_join_key_pos.push(seg.hash_values.len());
            }
            seg.hash_values.push(self.hash_value[logical_row_index]);
            seg.row_start_offset.push(seg.raw_data.len() as u64);

            let mut row_length = 0usize;
            row_length += fill_next_row_ptr(seg);
            row_length += fill_null_map(row_table_meta, &row, seg);
            row_length += self.fill_serialized_key_and_key_length_if_needed(
                row_table_meta,
                has_valid_key,
                logical_row_index,
                seg,
            );
            row_length += fill_row_data(row_table_meta, &row, seg);
            let rem = row_length % 8;
            if rem != 0 {
                seg.raw_data
                    .extend_from_slice(&FAKE_ADDR_PLACE_HOLDER[..8 - rem]);
            }
            self.row_number_in_current_row_table_seg[part_idx] += 1;
        }
        Ok(())
    }
}

/// Writes the zero-initialized null map directly into `seg.raw_data` and sets null bits in place.
// go: fillNullMap L2 (writes in place into raw_data without per-row bitmap allocation)
#[inline]
pub fn fill_null_map(
    row_table_meta: &JoinTableMeta,
    row: &Row<'_>,
    seg: &mut RowTableSegment,
) -> usize {
    let null_map_length = row_table_meta.null_map_length;
    if null_map_length > 0 {
        let start = seg.raw_data.len();
        seg.raw_data.resize(start + null_map_length, 0u8);
        let bitmap = &mut seg.raw_data[start..start + null_map_length];
        for (col_index_in_row_table, &col_index_in_row) in
            row_table_meta.row_columns_order.iter().enumerate()
        {
            if row.is_null(col_index_in_row) {
                let col_index_in_bitmap =
                    col_index_in_row_table + row_table_meta.col_offset_in_null_map;
                bitmap[col_index_in_bitmap / 8] |= 1u8 << (7 - (col_index_in_bitmap % 8));
            }
        }
        return null_map_length;
    }
    0
}

/// Writes the 8-byte zero `next_row_ptr` placeholder into `seg.raw_data`.
// go: fillNextRowPtr L1
#[inline]
pub fn fill_next_row_ptr(seg: &mut RowTableSegment) -> usize {
    seg.raw_data.extend_from_slice(&FAKE_ADDR_PLACE_HOLDER);
    SIZE_OF_NEXT_PTR
}

/// Writes saved column bytes (fixed-width raw bytes or `[len: u64 LE][raw]`) into `seg.raw_data`.
// go: fillRowData L2 (little-endian length write replacing unsafe.Slice)
#[inline]
pub fn fill_row_data(
    row_table_meta: &JoinTableMeta,
    row: &Row<'_>,
    seg: &mut RowTableSegment,
) -> usize {
    let mut append_row_length = 0usize;
    for (index, &col_idx) in row_table_meta.row_columns_order.iter().enumerate() {
        let col_size = row_table_meta.columns_size[index];
        if col_size > 0 {
            seg.raw_data.extend_from_slice(row.get_raw(col_idx));
            append_row_length += col_size as usize;
        } else {
            let raw = row.get_raw(col_idx);
            let length = raw.len() as u64;
            seg.raw_data.extend_from_slice(&length.to_le_bytes());
            append_row_length += SIZE_OF_LENGTH_FIELD;
            seg.raw_data.extend_from_slice(raw);
            append_row_length += raw.len();
        }
    }
    append_row_length
}
