//! go-file: pkg/executor/join/base_join_probe.go
//!
//! Base probe engine and `JoinProbeV2` dispatch for Hash Join v2 (block D12.6 Slice S2; spill /
//! restore probe methods land in S5; spec `specs/D12.6-hash-join/v2-spec.md` §4.3, §4.5.2, §5.2).
//!
//! Zero `unsafe` and zero hot-path `Arc` contention:
//! - Column destination maps (`build_col_dst_normal`, `build_col_dst_other_cond`,
//!   `probe_cols_normal`, `probe_cols_other_cond`) are precomputed once in `BaseJoinProbe::new`
//!   instead of allocating a `HashMap` every 32 matched rows (`rs-native-opt`).
//! - `MatchedRowInfo` stores a safe `(partition_idx, RowRef)` instead of `uintptr`.
//! - `EvalContext::type_ctx_ref()` borrows `&TypeContext` directly with zero `Arc<Location>` clones.

use std::collections::HashSet;
use std::hash::Hasher as _;

use tidb_base::Error;
use tidb_base::gostd::fnv;
use tidb_base::mysql;
use tidb_chunk::chunk::{
    self, Chunk, InitialCapacity, append_cell_from_raw_data, new_chunk_with_capacity,
};
use tidb_chunk::chunk_util::{copy_selected_rows, copy_selected_rows_with_row_id_func};
use tidb_codec::codec::serialize_keys;
use tidb_expression::chunk_executor::vectorized_filter;
use tidb_expression::context::EvalContext;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_parser::types::FieldType;
use tidb_planner::logicalop::logical_join::JoinType;
use tidb_types::context::Context as TypeContext;

use super::hash_join_spill::spillChunkSize;
use super::hash_join_v2_core::{HashJoinCtxV2Core, generate_partition_index, rehash};
use super::hash_table_v2::HashTableV2;
use super::inner_join_probe::InnerJoinProbe;
use super::join_row_table::{SIZE_OF_LENGTH_FIELD, SIZE_OF_NEXT_PTR};
use super::join_table_meta::{JoinTableMeta, KeyMode};
use super::outer_join_probe::{OuterJoinProbe, new_outer_join_probe};
use super::row_table_builder::resize_slice;
use super::tagged_ptr::{RowRef, TagPtrHelper};

/// Number of matched build rows buffered before batched column-wise materialization.
pub const BATCH_BUILD_ROW_SIZE: usize = 32;

/// Contiguous run of matched build rows for a single physical probe row (`offset`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OffsetAndLength {
    pub offset: usize,
    pub length: usize,
}

/// Safe Rust equivalent of Go's `matchedRowInfo` (uses `partition_idx` + `RowRef` instead of
/// `uintptr`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MatchedRowInfo {
    /// Logical probe row index in `current_chunk`.
    pub probe_row_index: usize,
    /// Partition index owning `row_ref` inside `HashTableV2::tables`.
    pub partition_idx: usize,
    /// Safe row reference `(seg_idx, row_idx)` inside `HashTableV2::tables[partition_idx]`.
    pub row_ref: RowRef,
    /// Current byte cursor inside the build row record for staged column decoding.
    pub build_row_offset: usize,
}

/// Paired hash value and logical probe row index within one partition.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PosAndHashValue {
    pub hash_value: u64,
    pub pos: usize,
}

/// Worker-private shared state for Hash Join v2 probe implementations (`InnerJoinProbe`,
/// `OuterJoinProbe`).
pub struct BaseJoinProbe {
    pub work_id: usize,
    pub current_chunk: Option<Chunk>,
    pub sel_rows: Vec<usize>,
    pub used_rows: Vec<usize>,

    /// Bucket head / current chain cursor per logical probe row.
    pub matched_rows_headers: Vec<RowRef>,
    /// Partition index per logical probe row (parallel to `matched_rows_headers`).
    pub matched_rows_part_idx: Vec<usize>,
    /// 64-bit FNV-1 hash value per logical probe row.
    pub matched_rows_hash_value: Vec<u64>,
    /// Serialized join keys per logical probe row.
    pub serialized_keys: Vec<Vec<u8>>,
    /// Indexed by physical row index (matches `vectorized_filter`).
    pub filter_vector: Vec<bool>,
    /// Indexed by physical row index (`true` if any probe key column is NULL).
    pub null_key_vector: Vec<bool>,
    /// Per-partition `(hash_value, logical_pos)` batches for cache-friendly lookup.
    pub hash_values: Vec<Vec<PosAndHashValue>>,

    pub current_probe_row: usize,
    pub matched_rows_for_current_probe_row: usize,
    pub chunk_rows: usize,
    pub cached_build_rows: Vec<MatchedRowInfo>,
    pub next_cached_build_row_index: usize,

    pub key_index: Vec<usize>,
    pub key_types: Vec<FieldType>,
    pub has_nullable_key: bool,
    pub max_chunk_size: usize,
    pub right_as_build_side: bool,
    pub l_used: Vec<usize>,
    pub r_used: Vec<usize>,
    pub l_used_in_other_condition: Vec<usize>,
    pub r_used_in_other_condition: Vec<usize>,
    pub probe_col_count: usize,

    /// Precomputed destination column index for each slot in `meta.row_columns_order` when
    /// materializing directly into the result chunk (`rs-native-opt`, eliminates per-32-row
    /// `HashMap` allocation).
    pub build_col_dst_normal: Vec<Option<usize>>,
    /// Precomputed destination column index for each slot in `0..meta.column_count_needed_for_other_condition`
    /// when materializing into `tmp_chk` for `other_condition` evaluation (`rs-native-opt`).
    pub build_col_dst_other_cond: Vec<Option<usize>>,
    /// Precomputed `(src_col, dst_col)` pairs for probe columns into the final result chunk.
    pub probe_cols_normal: Vec<(usize, usize)>,
    /// Precomputed deduplicated `(src_col, dst_col)` pairs for probe columns into `tmp_chk`
    /// (`rs-native-opt`, eliminates per-batch `HashSet` allocation).
    pub probe_cols_other_cond: Vec<(usize, usize)>,

    pub offset_and_length_array: Vec<OffsetAndLength>,

    /// Temporary joined chunk + row bookkeeping used when `other_condition` is non-empty.
    pub tmp_chk: Option<Chunk>,
    pub row_index_infos: Vec<MatchedRowInfo>,
    pub selected: Vec<bool>,

    /// Logical row indices routed to spilled partitions in the current chunk.
    pub spilled_idx: Vec<usize>,
    /// Probe spill chunk field types (`[0: UINT64 hash, 1: TypeBit key, 2..: probe cols]`),
    /// populated by `HashJoinV2Exec::open`.
    pub probe_spill_field_types: Vec<FieldType>,
    /// Per-partition in-memory probe spill staging chunks (flushed at `spillChunkSize`).
    pub spill_tmp_chk: Vec<Chunk>,
    /// Full staged probe spill chunks awaiting async `BlockingPool` flush by `ProbeWorkerV2`.
    pub pending_spill_chunks: Vec<(usize, Chunk)>,
    /// Recycled empty probe spill chunks returned by `ProbeWorkerV2` after disk flush.
    free_spill_chks: Vec<Chunk>,
    /// Column indices `[2, 3, ..., col_num - 1]` used by `Chunk::prune` on restored probe chunks.
    used_col_idx: Option<Vec<usize>>,

    pub probe_collision: u64,
}

impl BaseJoinProbe {
    /// Constructs a worker-private [`BaseJoinProbe`] and precomputes all column-mapping tables
    /// (`rs-native-opt`, spec §4.5.2 & §5.2 item 4).
    // glue: constructor factored out of NewJoinProbe with precomputed column maps
    pub fn new(
        ctx: &HashJoinCtxV2Core,
        work_id: usize,
        key_index: Vec<usize>,
        joined_column_types: &[FieldType],
        probe_key_types: Vec<FieldType>,
        right_as_build_side: bool,
    ) -> Self {
        let has_nullable_key = probe_key_types
            .iter()
            .any(|t| !mysql::has_not_null_flag(t.get_flag()));
        let meta = &ctx.hash_table_meta;
        let probe_col_count = joined_column_types
            .len()
            .saturating_sub(meta.total_column_number);

        // Precompute build column maps (mirrors Go base_join_probe.go:535-556).
        let (build_used, build_used_other, build_col_offset_normal, build_col_offset_other) =
            if right_as_build_side {
                (
                    ctx.r_used.as_slice(),
                    ctx.r_used_in_other_condition.as_slice(),
                    ctx.l_used.len(),
                    probe_col_count,
                )
            } else {
                (
                    ctx.l_used.as_slice(),
                    ctx.l_used_in_other_condition.as_slice(),
                    0,
                    0,
                )
            };

        let mut build_col_dst_normal = vec![None; meta.row_columns_order.len()];
        for (slot, &orig_col) in meta.row_columns_order.iter().enumerate() {
            // Go `for index, value := range usedCols { colIndexMap[value] = index + colOffset }`:
            // last occurrence wins if a column ever appears twice.
            if let Some(pos) = build_used.iter().rposition(|&v| v == orig_col) {
                build_col_dst_normal[slot] = Some(pos + build_col_offset_normal);
            }
        }

        let other_limit = meta
            .column_count_needed_for_other_condition
            .min(meta.row_columns_order.len());
        let mut build_col_dst_other_cond = vec![None; other_limit];
        if !build_used_other.is_empty() {
            let mut needed_set: HashSet<usize> =
                HashSet::with_capacity(build_used_other.len() + build_used.len());
            needed_set.extend(build_used_other.iter().copied());
            needed_set.extend(build_used.iter().copied());
            for (slot, &orig_col) in meta.row_columns_order[..other_limit].iter().enumerate() {
                if needed_set.contains(&orig_col) {
                    build_col_dst_other_cond[slot] = Some(orig_col + build_col_offset_other);
                }
            }
        }

        // Precompute probe column maps (mirrors Go base_join_probe.go:593-634).
        let (probe_used, probe_used_other, probe_col_offset_normal, probe_col_offset_other) =
            if right_as_build_side {
                (
                    ctx.l_used.as_slice(),
                    ctx.l_used_in_other_condition.as_slice(),
                    0,
                    0,
                )
            } else {
                (
                    ctx.r_used.as_slice(),
                    ctx.r_used_in_other_condition.as_slice(),
                    ctx.l_used.len(),
                    meta.total_column_number,
                )
            };

        let probe_cols_normal: Vec<(usize, usize)> = probe_used
            .iter()
            .enumerate()
            .map(|(idx, &col_idx)| (col_idx, idx + probe_col_offset_normal))
            .collect();

        let mut seen_probe_other = HashSet::with_capacity(probe_used_other.len());
        let mut probe_cols_other_cond = Vec::with_capacity(probe_used_other.len());
        for &col_idx in probe_used_other {
            if seen_probe_other.insert(col_idx) {
                probe_cols_other_cond.push((col_idx, col_idx + probe_col_offset_other));
            }
        }

        let sel_rows: Vec<usize> = (0..InitialCapacity).collect();
        let hash_values = (0..ctx.partition_number)
            .map(|_| Vec::with_capacity(InitialCapacity))
            .collect();
        let (tmp_chk, row_index_infos, selected) = if ctx.has_other_condition() {
            let mut tmp = chunk::new_chunk_with_capacity(joined_column_types, InitialCapacity);
            tmp.set_in_complete_chunk(true);
            (
                Some(tmp),
                Vec::with_capacity(InitialCapacity),
                Vec::with_capacity(InitialCapacity),
            )
        } else {
            (None, Vec::new(), Vec::new())
        };

        Self {
            work_id,
            current_chunk: None,
            sel_rows,
            used_rows: Vec::with_capacity(InitialCapacity),
            matched_rows_headers: Vec::with_capacity(InitialCapacity),
            matched_rows_part_idx: Vec::with_capacity(InitialCapacity),
            matched_rows_hash_value: Vec::with_capacity(InitialCapacity),
            serialized_keys: Vec::with_capacity(InitialCapacity),
            filter_vector: if ctx.probe_filter.is_empty() {
                Vec::new()
            } else {
                Vec::with_capacity(InitialCapacity)
            },
            null_key_vector: if has_nullable_key {
                Vec::with_capacity(InitialCapacity)
            } else {
                Vec::new()
            },
            hash_values,
            current_probe_row: 0,
            matched_rows_for_current_probe_row: 0,
            chunk_rows: 0,
            cached_build_rows: vec![MatchedRowInfo::default(); BATCH_BUILD_ROW_SIZE],
            next_cached_build_row_index: 0,
            key_index,
            key_types: probe_key_types,
            has_nullable_key,
            max_chunk_size: ctx.max_chunk_size,
            right_as_build_side,
            l_used: ctx.l_used.clone(),
            r_used: ctx.r_used.clone(),
            l_used_in_other_condition: ctx.l_used_in_other_condition.clone(),
            r_used_in_other_condition: ctx.r_used_in_other_condition.clone(),
            probe_col_count,
            build_col_dst_normal,
            build_col_dst_other_cond,
            probe_cols_normal,
            probe_cols_other_cond,
            offset_and_length_array: Vec::new(),
            tmp_chk,
            row_index_infos,
            selected,
            spilled_idx: Vec::new(),
            probe_spill_field_types: Vec::new(),
            spill_tmp_chk: Vec::new(),
            pending_spill_chunks: Vec::new(),
            free_spill_chks: Vec::new(),
            used_col_idx: None,
            probe_collision: 0,
        }
    }

    /// Configures the `[UINT64 hash, TypeBit serialized_key, probe_cols...]` field types for
    /// probe-side spill staging chunks (called in `HashJoinV2Exec::open`).
    // glue: decouples BaseJoinProbe from HashJoinSpillHelper back-pointer
    pub fn set_probe_spill_field_types(&mut self, types: Vec<FieldType>) {
        self.probe_spill_field_types = types;
        self.spill_tmp_chk.clear();
        self.pending_spill_chunks.clear();
        self.free_spill_chks.clear();
    }

    /// Drains full staged probe spill chunks for async `BlockingPool` write in `ProbeWorkerV2`.
    // glue: Rule-14 sync-Core / async-shell handoff for full probe spill chunks
    pub fn take_pending_spill_chunks(&mut self) -> Vec<(usize, Chunk)> {
        std::mem::take(&mut self.pending_spill_chunks)
    }

    /// Recycles an already-flushed empty probe spill chunk to avoid repeated heap allocation.
    // glue: chunk buffer reuse after BlockingPool flush
    pub fn recycle_spill_chunk(&mut self, mut chk: Chunk) {
        chk.reset();
        if self.free_spill_chks.len() < self.hash_values.len().max(4) {
            self.free_spill_chks.push(chk);
        }
    }

    // glue: recycle or allocate a probe spill staging chunk of capacity spillChunkSize
    #[inline]
    fn alloc_or_reuse_spill_chk(&mut self) -> Chunk {
        self.free_spill_chks.pop().unwrap_or_else(|| {
            new_chunk_with_capacity(&self.probe_spill_field_types, spillChunkSize)
        })
    }

    // glue: lazily allocate per-partition probe spill staging chunks
    #[inline]
    fn ensure_spill_tmp_chks(&mut self, partition_number: usize) {
        if self.spill_tmp_chk.is_empty() && !self.probe_spill_field_types.is_empty() {
            self.spill_tmp_chk = (0..partition_number)
                .map(|_| new_chunk_with_capacity(&self.probe_spill_field_types, spillChunkSize))
                .collect();
        }
    }

    // glue: stage one probe row into spill_tmp_chk[part_index] and queue full chunks for async flush
    #[inline]
    fn append_row_to_spill_buf(
        &mut self,
        part_index: usize,
        hash_value: u64,
        serialized_key: &[u8],
        row: tidb_chunk::row::Row<'_>,
    ) -> Result<(), Error> {
        debug_assert!(
            part_index < self.spill_tmp_chk.len(),
            "probe spill buffers not initialized for partition {part_index} (len={})",
            self.spill_tmp_chk.len()
        );
        if part_index >= self.spill_tmp_chk.len() {
            return Err(Error::plain(
                "probe spill buffers not initialized for spilled partition",
            ));
        }
        let is_full = {
            let tmp = &mut self.spill_tmp_chk[part_index];
            tmp.append_uint64(0, hash_value);
            tmp.append_bytes(1, serialized_key);
            tmp.append_partial_row(2, row);
            tmp.is_full()
        };
        if is_full {
            let fresh = self.alloc_or_reuse_spill_chk();
            let full = std::mem::replace(&mut self.spill_tmp_chk[part_index], fresh);
            self.pending_spill_chunks.push((part_index, full));
        }
        Ok(())
    }

    /// Returns accumulated hash collision count during probe.
    // go: baseJoinProbe.GetProbeCollision L1
    #[inline]
    pub const fn get_probe_collision(&self) -> u64 {
        self.probe_collision
    }

    /// Resets hash collision counter to 0.
    // go: baseJoinProbe.ResetProbeCollision L1
    #[inline]
    pub fn reset_probe_collision(&mut self) {
        self.probe_collision = 0;
    }

    /// Returns true if no chunk is loaded or all logical rows of `current_chunk` have been probed.
    // go: baseJoinProbe.IsCurrentChunkProbeDone L1
    #[inline]
    pub const fn is_current_chunk_probe_done(&self) -> bool {
        self.current_chunk.is_none() || self.current_probe_row >= self.chunk_rows
    }

    /// Takes back the probe chunk for channel recycling once `is_current_chunk_probe_done()`.
    // glue: returns owned probe Chunk to S3 probe_chk_resource_ch without cloning
    pub fn take_current_chunk(&mut self) -> Option<Chunk> {
        self.current_chunk.take()
    }

    /// Flushes any remaining cached build rows and appends the matched probe rows to `joined_chk`.
    // go: baseJoinProbe.finishCurrentLookupLoop L1
    pub fn finish_current_lookup_loop(
        &mut self,
        joined_chk: &mut Chunk,
        ht: &HashTableV2,
        ctx: &HashJoinCtxV2Core,
    ) {
        if self.next_cached_build_row_index > 0 {
            self.batch_construct_build_rows(joined_chk, 0, ctx.has_other_condition(), ht, ctx);
        }
        self.finish_lookup_current_probe_row();
        self.append_probe_row_to_chunk(joined_chk, ctx.has_other_condition());
    }

    /// Prepares a new probe chunk: runs optional `probe_filter`, serializes probe keys, hashes
    /// with FNV-1 64-bit, partitions, and performs batched bucket head lookups.
    // go: baseJoinProbe.SetChunkForProbe L2 (takes owned Chunk + explicit Core refs per Rule 14; spilled_partitions seam ready for S5)
    #[allow(clippy::too_many_arguments)]
    pub fn set_chunk_for_probe(
        &mut self,
        mut chk: Chunk,
        type_ctx: &TypeContext,
        eval_ctx: &dyn EvalContext,
        eval_state: &EvalState,
        rpn: &mut RpnState,
        ctx: &HashJoinCtxV2Core,
        ht: &HashTableV2,
        tag_helper: &TagPtrHelper,
        spilled_partitions: &[bool],
    ) -> Result<(), Error> {
        if self.current_chunk.is_some() && self.current_probe_row < self.chunk_rows {
            return Err(Error::plain("Previous chunk is not probed yet"));
        }
        if self.right_as_build_side && self.tmp_chk.is_some() {
            debug_assert_eq!(
                chk.num_cols(),
                self.probe_col_count,
                "probe chunk column count must match joined_column_types"
            );
        }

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
            if self.sel_rows.len() < logical_rows {
                self.sel_rows.clear();
                self.sel_rows.extend(0..logical_rows);
            }
            self.used_rows.clear();
            self.used_rows
                .extend_from_slice(&self.sel_rows[..logical_rows]);
        }

        resize_slice(&mut self.matched_rows_headers, logical_rows);
        resize_slice(&mut self.matched_rows_part_idx, logical_rows);
        resize_slice(&mut self.matched_rows_hash_value, logical_rows);
        for hv in &mut self.hash_values {
            hv.clear();
        }
        let has_probe_filter = !ctx.probe_filter.is_empty();
        if has_probe_filter {
            resize_slice(&mut self.filter_vector, physical_rows);
        }
        if self.has_nullable_key {
            resize_slice(&mut self.null_key_vector, physical_rows);
            self.null_key_vector.fill(false);
        }
        if self.serialized_keys.len() >= logical_rows {
            self.serialized_keys.truncate(logical_rows);
            for buf in &mut self.serialized_keys {
                buf.clear();
            }
        } else {
            for buf in &mut self.serialized_keys {
                buf.clear();
            }
            self.serialized_keys.resize_with(logical_rows, Vec::new);
        }

        if has_probe_filter {
            self.filter_vector = vectorized_filter(
                eval_ctx,
                eval_state,
                rpn,
                ctx.enable_vectorized_expression,
                &ctx.probe_filter,
                &mut chk,
                std::mem::take(&mut self.filter_vector),
            )?;
        }

        let filter_opt = has_probe_filter.then_some(self.filter_vector.as_slice());
        for (i, &col_idx) in self.key_index.iter().enumerate() {
            let null_opt = self
                .has_nullable_key
                .then_some(self.null_key_vector.as_mut_slice());
            serialize_keys(
                type_ctx,
                &chk,
                &self.key_types[i],
                col_idx,
                &self.used_rows,
                filter_opt,
                null_opt,
                ctx.hash_table_meta.serialize_modes[i],
                &mut self.serialized_keys,
            )?;
        }

        if spilled_partitions.iter().any(|&s| s) {
            self.ensure_spill_tmp_chks(ctx.partition_number);
        }

        self.spilled_idx.clear();
        let mut h = fnv::new64();
        for logical_row_index in 0..self.used_rows.len() {
            let physical_row_index = self.used_rows[logical_row_index];
            if (has_probe_filter && !self.filter_vector[physical_row_index])
                || (self.has_nullable_key && self.null_key_vector[physical_row_index])
            {
                self.matched_rows_headers[logical_row_index] = RowRef::NIL;
                self.matched_rows_hash_value[logical_row_index] = 0;
                self.matched_rows_part_idx[logical_row_index] = 0;
                continue;
            }
            h.reset();
            h.write(&self.serialized_keys[logical_row_index]);
            let hash_value = h.sum64();
            self.matched_rows_hash_value[logical_row_index] = hash_value;
            let part_index = generate_partition_index(hash_value, ctx.partition_mask_offset);
            self.matched_rows_part_idx[logical_row_index] = part_index;

            if spilled_partitions.get(part_index).copied().unwrap_or(false) {
                debug_assert!(
                    part_index < self.spill_tmp_chk.len(),
                    "probe spill buffers not initialized for partition {part_index} (len={})",
                    self.spill_tmp_chk.len()
                );
                if part_index >= self.spill_tmp_chk.len() {
                    return Err(Error::plain(
                        "probe spill buffers not initialized for spilled partition",
                    ));
                }
                let is_full = {
                    let tmp = &mut self.spill_tmp_chk[part_index];
                    tmp.append_uint64(0, hash_value);
                    tmp.append_bytes(1, &self.serialized_keys[logical_row_index]);
                    tmp.append_partial_row(2, chk.get_row(logical_row_index));
                    tmp.is_full()
                };
                if is_full {
                    let fresh = self.alloc_or_reuse_spill_chk();
                    let full = std::mem::replace(&mut self.spill_tmp_chk[part_index], fresh);
                    self.pending_spill_chunks.push((part_index, full));
                }
                self.spilled_idx.push(logical_row_index);
                self.matched_rows_headers[logical_row_index] = RowRef::NIL;
            } else {
                self.hash_values[part_index].push(PosAndHashValue {
                    hash_value,
                    pos: logical_row_index,
                });
            }
        }

        let all_spilled = !spilled_partitions.is_empty()
            && spilled_partitions.len() >= ctx.partition_number
            && spilled_partitions[..ctx.partition_number]
                .iter()
                .all(|&s| s);
        self.current_probe_row = if all_spilled { logical_rows } else { 0 };

        for part_idx in 0..ctx.partition_number {
            if self.hash_values[part_idx].is_empty() {
                continue;
            }
            let st = ht.tables[part_idx]
                .as_ref()
                .expect("subTable must exist before probe lookup");
            for entry in &self.hash_values[part_idx] {
                self.matched_rows_headers[entry.pos] = st.lookup(entry.hash_value, tag_helper);
            }
        }

        self.chunk_rows = logical_rows;
        self.current_chunk = Some(chk);
        Ok(())
    }

    /// Loads a restored `[0: UINT64 old_hash, 1: TypeBit serialized_key, 2..: probe_cols]` chunk,
    /// re-hashes keys for the current restore round, stages rows landing in re-spilled partitions,
    /// and probes remaining rows against `ht` (Go `baseJoinProbe.SetRestoredChunkForProbe`).
    // go: baseJoinProbe.SetRestoredChunkForProbe L2 (asserts chk.sel().is_none(); queues full spill chunks for BlockingPool flush in ProbeWorkerV2)
    pub fn set_restored_chunk_for_probe(
        &mut self,
        chk: &Chunk,
        ctx: &HashJoinCtxV2Core,
        ht: &HashTableV2,
        tag_helper: &TagPtrHelper,
        spilled_partitions: &[bool],
    ) -> Result<(), Error> {
        if self.current_chunk.is_some() && self.current_probe_row < self.chunk_rows {
            return Err(Error::plain("Previous chunk is not probed yet"));
        }
        assert!(chk.sel().is_none(), "chk.Sel() != nil");

        let col_num = chk.num_cols();
        let used_col_idx = self
            .used_col_idx
            .get_or_insert_with(|| (2..col_num).collect());
        let pruned = chk.prune(used_col_idx);

        let logical_rows = chk.num_rows();
        self.chunk_rows = logical_rows;
        if self.sel_rows.len() < logical_rows {
            self.sel_rows.clear();
            self.sel_rows.extend(0..logical_rows);
        }
        self.used_rows.clear();
        self.used_rows
            .extend_from_slice(&self.sel_rows[..logical_rows]);

        resize_slice(&mut self.matched_rows_headers, logical_rows);
        resize_slice(&mut self.matched_rows_part_idx, logical_rows);
        resize_slice(&mut self.matched_rows_hash_value, logical_rows);
        for hv in &mut self.hash_values {
            hv.clear();
        }
        if self.serialized_keys.len() >= logical_rows {
            self.serialized_keys.truncate(logical_rows);
            for buf in &mut self.serialized_keys {
                buf.clear();
            }
        } else {
            for buf in &mut self.serialized_keys {
                buf.clear();
            }
            self.serialized_keys.resize_with(logical_rows, Vec::new);
        }

        if spilled_partitions.iter().any(|&s| s) {
            self.ensure_spill_tmp_chks(ctx.partition_number);
        }

        let hash_value_col = chk.column(0);
        let serialized_keys_col = chk.column(1);
        self.spilled_idx.clear();

        for idx in 0..logical_rows {
            let old_hash_value = hash_value_col.get_uint64(idx);
            let new_hash_val = rehash(old_hash_value);
            self.matched_rows_hash_value[idx] = new_hash_val;
            let part_index = generate_partition_index(new_hash_val, ctx.partition_mask_offset);
            self.matched_rows_part_idx[idx] = part_index;
            let serialized_key_bytes = serialized_keys_col.get_bytes(idx);

            if spilled_partitions.get(part_index).copied().unwrap_or(false) {
                self.append_row_to_spill_buf(
                    part_index,
                    new_hash_val,
                    serialized_key_bytes,
                    pruned.get_row(idx),
                )?;
                self.spilled_idx.push(idx);
                self.matched_rows_headers[idx] = RowRef::NIL;
            } else {
                self.hash_values[part_index].push(PosAndHashValue {
                    hash_value: new_hash_val,
                    pos: idx,
                });
                self.serialized_keys[idx].extend_from_slice(serialized_key_bytes);
                let st = ht.tables[part_index]
                    .as_ref()
                    .expect("subTable must exist before restore probe lookup");
                self.matched_rows_headers[idx] = st.lookup(new_hash_val, tag_helper);
            }
        }

        let all_spilled = !spilled_partitions.is_empty()
            && spilled_partitions.len() >= ctx.partition_number
            && spilled_partitions[..ctx.partition_number]
                .iter()
                .all(|&s| s);
        self.current_probe_row = if all_spilled { logical_rows } else { 0 };
        self.current_chunk = Some(pruned);
        Ok(())
    }

    /// Drains any remaining buffered probe spill rows across all partitions for async flush
    /// onto `BlockingPool` (Go `baseJoinProbe.SpillRemainingProbeChunks`).
    // go: baseJoinProbe.SpillRemainingProbeChunks L2 (returns non-empty staged chunks for async BlockingPool write in ProbeWorkerV2)
    pub fn spill_remaining_probe_chunks(&mut self) -> Vec<(usize, Chunk)> {
        let mut out = std::mem::take(&mut self.pending_spill_chunks);
        if self.spill_tmp_chk.is_empty() {
            return out;
        }
        for part_id in 0..self.spill_tmp_chk.len() {
            if self.spill_tmp_chk[part_id].num_rows() > 0 {
                let fresh = self.alloc_or_reuse_spill_chk();
                let chk = std::mem::replace(&mut self.spill_tmp_chk[part_id], fresh);
                out.push((part_id, chk));
            }
        }
        out
    }

    /// Records the matched count for `current_probe_row` into `offset_and_length_array`.
    // go: baseJoinProbe.finishLookupCurrentProbeRow L1
    #[inline]
    pub fn finish_lookup_current_probe_row(&mut self) {
        if self.matched_rows_for_current_probe_row > 0 {
            self.offset_and_length_array.push(OffsetAndLength {
                offset: self.used_rows[self.current_probe_row],
                length: self.matched_rows_for_current_probe_row,
            });
        }
        self.matched_rows_for_current_probe_row = 0;
    }

    /// Resets transient probe caches between spill-restore rounds.
    // go: baseJoinProbe.ResetProbe L2 (reuses slice capacity instead of GC-avoiding realloc; also resets current chunk/spill staging state)
    pub fn reset_probe(&mut self, has_other_condition: bool) {
        self.cached_build_rows.fill(MatchedRowInfo::default());
        self.next_cached_build_row_index = 0;
        self.current_chunk = None;
        self.current_probe_row = 0;
        self.chunk_rows = 0;
        self.spilled_idx.clear();
        self.pending_spill_chunks.clear();
        for chk in &mut self.spill_tmp_chk {
            chk.reset();
        }
        if has_other_condition {
            self.row_index_infos.clear();
        }
    }

    /// Buffers a [`MatchedRowInfo`] (with its existing `build_row_offset`) for batched build-side
    /// column materialization (used after `other_condition` filtering).
    // go: baseJoinProbe.appendBuildRowToCachedBuildRowsV2 L1
    #[inline]
    pub fn append_build_row_to_cached_build_rows_v2(
        &mut self,
        row_info: MatchedRowInfo,
        chk: &mut Chunk,
        current_column_index_in_row: usize,
        for_other_condition: bool,
        ht: &HashTableV2,
        ctx: &HashJoinCtxV2Core,
    ) {
        self.cached_build_rows[self.next_cached_build_row_index] = row_info;
        self.next_cached_build_row_index += 1;
        if self.next_cached_build_row_index == BATCH_BUILD_ROW_SIZE {
            self.batch_construct_build_rows(
                chk,
                current_column_index_in_row,
                for_other_condition,
                ht,
                ctx,
            );
        }
    }

    /// Buffers a newly matched build row `(partition_idx, row_ref)` with `build_row_offset = 0`.
    // go: baseJoinProbe.appendBuildRowToCachedBuildRowsV1 L2 (uses safe (partition_idx, RowRef) instead of unsafe.Pointer)
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub fn append_build_row_to_cached_build_rows_v1(
        &mut self,
        probe_row_index: usize,
        partition_idx: usize,
        row_ref: RowRef,
        chk: &mut Chunk,
        current_column_index_in_row: usize,
        for_other_condition: bool,
        ht: &HashTableV2,
        ctx: &HashJoinCtxV2Core,
    ) {
        self.cached_build_rows[self.next_cached_build_row_index] = MatchedRowInfo {
            probe_row_index,
            partition_idx,
            row_ref,
            build_row_offset: 0,
        };
        self.next_cached_build_row_index += 1;
        if self.next_cached_build_row_index == BATCH_BUILD_ROW_SIZE {
            self.batch_construct_build_rows(
                chk,
                current_column_index_in_row,
                for_other_condition,
                ht,
                ctx,
            );
        }
    }

    /// Materializes `cached_build_rows[0..next_cached_build_row_index]` into `chk` and records
    /// them into `row_index_infos` when `for_other_condition` is true.
    // go: baseJoinProbe.batchConstructBuildRows L1
    pub fn batch_construct_build_rows(
        &mut self,
        chk: &mut Chunk,
        current_column_index_in_row: usize,
        for_other_condition: bool,
        ht: &HashTableV2,
        ctx: &HashJoinCtxV2Core,
    ) {
        self.append_build_row_to_chunk(
            chk,
            current_column_index_in_row,
            for_other_condition,
            ht,
            ctx,
        );
        if for_other_condition {
            self.row_index_infos
                .extend_from_slice(&self.cached_build_rows[..self.next_cached_build_row_index]);
        }
        self.next_cached_build_row_index = 0;
    }

    /// Resets per-call probe buffers and returns the remaining output capacity in `out_chk`.
    // go: baseJoinProbe.prepareForProbe L2 (resets tmp_chk in place; caller borrows tmp_chk vs out_chk without aliased &mut)
    pub fn prepare_for_probe(&mut self, out_chk: &Chunk, has_other_condition: bool) -> usize {
        self.offset_and_length_array.clear();
        self.next_cached_build_row_index = 0;
        self.matched_rows_for_current_probe_row = 0;
        if has_other_condition {
            if let Some(tmp) = self.tmp_chk.as_mut() {
                tmp.reset();
            }
            self.row_index_infos.clear();
            self.selected.clear();
        }
        out_chk.required_rows().saturating_sub(out_chk.num_rows())
    }

    /// Dispatches build-side column materialization into `chk` for normal or `other_condition`
    /// mode.
    // go: baseJoinProbe.appendBuildRowToChunk L1
    pub fn append_build_row_to_chunk(
        &mut self,
        chk: &mut Chunk,
        current_column_index_in_row: usize,
        for_other_condition: bool,
        ht: &HashTableV2,
        ctx: &HashJoinCtxV2Core,
    ) {
        let has_used_cols = if self.right_as_build_side {
            if for_other_condition {
                !self.r_used_in_other_condition.is_empty()
            } else {
                !self.r_used.is_empty()
            }
        } else if for_other_condition {
            !self.l_used_in_other_condition.is_empty()
        } else {
            !self.l_used.is_empty()
        };
        self.append_build_row_to_chunk_internal(
            chk,
            has_used_cols,
            for_other_condition,
            current_column_index_in_row,
            ht,
            &ctx.hash_table_meta,
        );
    }

    /// Column-wise materialization of `cached_build_rows[..next_cached_build_row_index]` into
    /// `chk` using precomputed `build_col_dst_*` maps (`rs-native-opt`, zero `HashMap` allocation).
    // go: baseJoinProbe.appendBuildRowToChunkInternal L2 (uses precomputed Vec maps and safe RowRef slices instead of per-batch HashMap + unsafe.Pointer, rs-native-opt)
    pub fn append_build_row_to_chunk_internal(
        &mut self,
        chk: &mut Chunk,
        has_used_cols: bool,
        for_other_condition: bool,
        current_column_in_row: usize,
        ht: &HashTableV2,
        meta: &JoinTableMeta,
    ) {
        let chk_rows = chk.num_rows();
        let need_update_virtual_row = current_column_in_row == 0;
        let batch_len = self.next_cached_build_row_index;
        if !has_used_cols || batch_len == 0 {
            if need_update_virtual_row {
                chk.set_num_virtual_rows(chk_rows + batch_len);
            }
            return;
        }

        let stride = meta.row_stride();
        for info in &mut self.cached_build_rows[..batch_len] {
            if info.build_row_offset == 0 {
                let row_bytes = ht.tables[info.partition_idx]
                    .as_ref()
                    .unwrap()
                    .get_row_slice_by_ref(info.row_ref, stride)
                    .expect("valid RowRef");
                info.build_row_offset = meta.advance_to_row_data(row_bytes);
            }
        }

        let dst_map = if for_other_condition {
            &self.build_col_dst_other_cond
        } else {
            &self.build_col_dst_normal
        };
        let columns_to_append = if for_other_condition {
            meta.column_count_needed_for_other_condition
                .min(meta.row_columns_order.len())
        } else {
            meta.row_columns_order.len()
        };

        for (column_index, &dst_col_opt) in dst_map
            .iter()
            .enumerate()
            .take(columns_to_append)
            .skip(current_column_in_row)
        {
            if let Some(dst_col_idx) = dst_col_opt {
                let dst_col = chk.column_mut(dst_col_idx);
                for info in &mut self.cached_build_rows[..batch_len] {
                    let row_bytes = ht.tables[info.partition_idx]
                        .as_ref()
                        .unwrap()
                        .get_row_slice_by_ref(info.row_ref, stride)
                        .expect("valid RowRef");
                    // Row bytes are strictly immutable during probe because `used` lives in an
                    // independent per-segment atomic bitmap (spec §4.3).
                    dst_col.append_null_bitmap(!meta.is_column_null(row_bytes, column_index));
                    info.build_row_offset =
                        append_cell_from_raw_data(dst_col, row_bytes, info.build_row_offset);
                }
            } else if meta.columns_size[column_index] < 0 {
                for info in &mut self.cached_build_rows[..batch_len] {
                    let row_bytes = ht.tables[info.partition_idx]
                        .as_ref()
                        .unwrap()
                        .get_row_slice_by_ref(info.row_ref, stride)
                        .expect("valid RowRef");
                    let size = u64::from_le_bytes(
                        row_bytes
                            [info.build_row_offset..info.build_row_offset + SIZE_OF_LENGTH_FIELD]
                            .try_into()
                            .unwrap(),
                    ) as usize;
                    info.build_row_offset += SIZE_OF_LENGTH_FIELD + size;
                }
            } else {
                let col_size = meta.columns_size[column_index] as usize;
                for info in &mut self.cached_build_rows[..batch_len] {
                    info.build_row_offset += col_size;
                }
            }
        }

        if need_update_virtual_row {
            chk.set_num_virtual_rows(chk_rows + batch_len);
        }
    }

    /// Dispatches probe-side column materialization into `chk`.
    // go: baseJoinProbe.appendProbeRowToChunk L1
    pub fn append_probe_row_to_chunk(&self, chk: &mut Chunk, has_other_condition: bool) {
        let Some(probe_chk) = self.current_chunk.as_ref() else {
            return;
        };
        let pairs = if has_other_condition {
            &self.probe_cols_other_cond
        } else {
            &self.probe_cols_normal
        };
        self.append_probe_row_to_chunk_internal(chk, probe_chk, pairs);
    }

    /// Appends matched probe-side cells in batches using precomputed `(src_col, dst_col)` pairs
    /// (`rs-native-opt`, zero `HashSet` allocation).
    // go: baseJoinProbe.appendProbeRowToChunkInternal L2 (uses precomputed deduplicated column pairs, rs-native-opt)
    pub fn append_probe_row_to_chunk_internal(
        &self,
        chk: &mut Chunk,
        probe_chk: &Chunk,
        col_pairs: &[(usize, usize)],
    ) {
        if col_pairs.is_empty() || self.offset_and_length_array.is_empty() {
            return;
        }
        for &(src_col_idx, dst_col_idx) in col_pairs {
            let src_col = probe_chk.column(src_col_idx);
            let dst_col = chk.column_mut(dst_col_idx);
            for ol in &self.offset_and_length_array {
                dst_col.append_cell_n_times(src_col, ol.offset, ol.length);
            }
        }
    }

    /// Copies rows that passed `other_condition` (`self.selected`) from `joined_chk` (plus any
    /// remaining build/probe columns not materialized into `joined_chk`) into `out_chk`.
    // go: baseJoinProbe.buildResultAfterOtherCondition L1
    pub fn build_result_after_other_condition(
        &mut self,
        out_chk: &mut Chunk,
        joined_chk: &Chunk,
        ht: &HashTableV2,
        ctx: &HashJoinCtxV2Core,
    ) {
        let row_count = out_chk.num_rows();
        let (probe_used, probe_col_offset, probe_col_offset_in_joined) = if self.right_as_build_side
        {
            (self.l_used.as_slice(), 0usize, 0usize)
        } else {
            (
                self.r_used.as_slice(),
                self.l_used.len(),
                ctx.hash_table_meta.total_column_number,
            )
        };

        let probe_chk = self
            .current_chunk
            .as_ref()
            .expect("current_chunk must exist during build_result_after_other_condition");
        for (index, &col_index) in probe_used.iter().enumerate() {
            let dst_col = out_chk.column_mut(index + probe_col_offset);
            let joined_col = joined_chk.column(col_index + probe_col_offset_in_joined);
            if joined_col.rows() > 0 {
                copy_selected_rows(dst_col, joined_col, &self.selected);
            } else {
                let src_col = probe_chk.column(col_index);
                copy_selected_rows_with_row_id_func(
                    dst_col,
                    src_col,
                    &self.selected,
                    0,
                    self.selected.len(),
                    |i| self.used_rows[self.row_index_infos[i].probe_row_index],
                );
            }
        }

        let (build_used, build_col_offset, build_col_offset_in_joined) = if self.right_as_build_side
        {
            (
                self.r_used.as_slice(),
                self.l_used.len(),
                probe_chk.num_cols(),
            )
        } else {
            (self.l_used.as_slice(), 0usize, 0usize)
        };

        let mut has_remain_cols = false;
        for (index, &col_index) in build_used.iter().enumerate() {
            let dst_col = out_chk.column_mut(index + build_col_offset);
            let src_col = joined_chk.column(col_index + build_col_offset_in_joined);
            if src_col.rows() > 0 {
                copy_selected_rows(dst_col, src_col, &self.selected);
            } else {
                has_remain_cols = true;
            }
        }

        if has_remain_cols {
            let start_col = ctx.hash_table_meta.column_count_needed_for_other_condition;
            self.next_cached_build_row_index = 0;
            let sel_len = self.selected.len();
            for i in 0..sel_len {
                if self.selected[i] {
                    let info = self.row_index_infos[i];
                    self.append_build_row_to_cached_build_rows_v2(
                        info, out_chk, start_col, false, ht, ctx,
                    );
                }
            }
            if self.next_cached_build_row_index > 0 {
                self.batch_construct_build_rows(out_chk, start_col, false, ht, ctx);
            }
        }

        let rows_added = self.selected.iter().filter(|&&s| s).count();
        out_chk.set_num_virtual_rows(row_count + rows_added);
    }
}

/// Checks `killer` for query cancellation / memory-limit kill signals.
// go: checkSQLKiller L2 (failpoint injection not ported)
#[inline]
pub fn check_sql_killer(killer: &SqlKiller) -> Result<(), Error> {
    killer.handle_signal()
}

/// Compares a probe row's serialized key bytes against a candidate build row's key bytes.
// go: isKeyMatched L2 (safe byte slice comparison replacing unsafe.Pointer deref)
#[inline]
pub fn is_key_matched(
    key_mode: KeyMode,
    serialized_key: &[u8],
    row_bytes: &[u8],
    meta: &JoinTableMeta,
) -> bool {
    let base = meta.null_map_length + SIZE_OF_NEXT_PTR;
    match key_mode {
        KeyMode::OneInt64 => serialized_key[..8] == row_bytes[base..base + 8],
        KeyMode::FixedSerializedKey => {
            let len = meta.join_keys_length as usize;
            serialized_key == &row_bytes[base..base + len]
        }
        KeyMode::VariableSerializedKey => {
            let key_len = meta.get_serialized_key_length(row_bytes) as usize;
            let start = base + SIZE_OF_LENGTH_FIELD;
            serialized_key == &row_bytes[start..start + key_len]
        }
    }
}

/// Static-dispatch enum replacing Go's `ProbeV2` interface (zero vtable overhead in hot loops).
pub enum JoinProbeV2 {
    Inner(InnerJoinProbe),
    Outer(OuterJoinProbe),
}

/// Constructs a [`JoinProbeV2`] matching Go's `NewJoinProbe` (`base_join_probe.go:712-768`).
// go: NewJoinProbe L1
pub fn new_join_probe(
    ctx: &HashJoinCtxV2Core,
    work_id: usize,
    join_type: JoinType,
    key_index: Vec<usize>,
    joined_column_types: &[FieldType],
    probe_key_types: Vec<FieldType>,
    right_as_build_side: bool,
) -> JoinProbeV2 {
    let base = BaseJoinProbe::new(
        ctx,
        work_id,
        key_index,
        joined_column_types,
        probe_key_types,
        right_as_build_side,
    );
    match join_type {
        JoinType::InnerJoin => JoinProbeV2::Inner(InnerJoinProbe { base }),
        JoinType::LeftOuterJoin => JoinProbeV2::Outer(new_outer_join_probe(
            base,
            !right_as_build_side,
            right_as_build_side,
        )),
        JoinType::RightOuterJoin => JoinProbeV2::Outer(new_outer_join_probe(
            base,
            right_as_build_side,
            right_as_build_side,
        )),
        other => panic!("unsupported join type for hash join v2: {other:?}"),
    }
}

impl JoinProbeV2 {
    // glue: dispatch SetChunkForProbe across Inner / Outer probe variants
    #[allow(clippy::too_many_arguments)]
    pub fn set_chunk_for_probe(
        &mut self,
        chk: Chunk,
        type_ctx: &TypeContext,
        eval_ctx: &dyn EvalContext,
        eval_state: &EvalState,
        rpn: &mut RpnState,
        ctx: &HashJoinCtxV2Core,
        ht: &HashTableV2,
        tag_helper: &TagPtrHelper,
        spilled_partitions: &[bool],
    ) -> Result<(), Error> {
        match self {
            Self::Inner(p) => p.base.set_chunk_for_probe(
                chk,
                type_ctx,
                eval_ctx,
                eval_state,
                rpn,
                ctx,
                ht,
                tag_helper,
                spilled_partitions,
            ),
            Self::Outer(p) => p.set_chunk_for_probe(
                chk,
                type_ctx,
                eval_ctx,
                eval_state,
                rpn,
                ctx,
                ht,
                tag_helper,
                spilled_partitions,
            ),
        }
    }

    // glue: dispatch Probe across Inner / Outer probe variants
    #[allow(clippy::too_many_arguments)]
    pub fn probe(
        &mut self,
        out_chk: &mut Chunk,
        eval_ctx: &dyn EvalContext,
        eval_state: &EvalState,
        rpn: &mut RpnState,
        ctx: &HashJoinCtxV2Core,
        ht: &HashTableV2,
        tag_helper: &TagPtrHelper,
        killer: &SqlKiller,
    ) -> Result<(), Error> {
        match self {
            Self::Inner(p) => p.probe(
                out_chk, eval_ctx, eval_state, rpn, ctx, ht, tag_helper, killer,
            ),
            Self::Outer(p) => p.probe(
                out_chk, eval_ctx, eval_state, rpn, ctx, ht, tag_helper, killer,
            ),
        }
    }

    // glue: dispatch IsCurrentChunkProbeDone
    #[inline]
    pub fn is_current_chunk_probe_done(&self) -> bool {
        match self {
            Self::Inner(p) => p.base.is_current_chunk_probe_done(),
            Self::Outer(p) => p.base.is_current_chunk_probe_done(),
        }
    }

    // glue: take owned probe chunk back for S3 channel recycling
    pub fn take_current_chunk(&mut self) -> Option<Chunk> {
        match self {
            Self::Inner(p) => p.base.take_current_chunk(),
            Self::Outer(p) => p.base.take_current_chunk(),
        }
    }

    // glue: dispatch NeedScanRowTable
    #[inline]
    pub fn need_scan_row_table(&self) -> bool {
        match self {
            Self::Inner(p) => p.need_scan_row_table(),
            Self::Outer(p) => p.need_scan_row_table(),
        }
    }

    // glue: dispatch InitForScanRowTable
    pub fn init_for_scan_row_table(&mut self, ht: &HashTableV2, concurrency: usize) {
        match self {
            Self::Inner(p) => p.init_for_scan_row_table(),
            Self::Outer(p) => p.init_for_scan_row_table(ht, concurrency),
        }
    }

    // glue: dispatch IsScanRowTableDone
    #[inline]
    pub fn is_scan_row_table_done(&self) -> bool {
        match self {
            Self::Inner(p) => p.is_scan_row_table_done(),
            Self::Outer(p) => p.is_scan_row_table_done(),
        }
    }

    // glue: dispatch ScanRowTable
    pub fn scan_row_table(
        &mut self,
        out_chk: &mut Chunk,
        ht: &HashTableV2,
        ctx: &HashJoinCtxV2Core,
        killer: &SqlKiller,
    ) -> Result<(), Error> {
        match self {
            Self::Inner(p) => p.scan_row_table(),
            Self::Outer(p) => p.scan_row_table(out_chk, ht, ctx, killer),
        }
    }

    // glue: dispatch GetProbeCollision
    #[inline]
    pub fn get_probe_collision(&self) -> u64 {
        match self {
            Self::Inner(p) => p.base.get_probe_collision(),
            Self::Outer(p) => p.base.get_probe_collision(),
        }
    }

    // glue: dispatch ResetProbeCollision
    #[inline]
    pub fn reset_probe_collision(&mut self) {
        match self {
            Self::Inner(p) => p.base.reset_probe_collision(),
            Self::Outer(p) => p.base.reset_probe_collision(),
        }
    }

    // glue: dispatch ResetProbe
    pub fn reset_probe(&mut self, has_other_condition: bool) {
        match self {
            Self::Inner(p) => p.base.reset_probe(has_other_condition),
            Self::Outer(p) => p.reset_probe(has_other_condition),
        }
    }

    // glue: configure probe spill field types
    pub fn set_probe_spill_field_types(&mut self, types: Vec<FieldType>) {
        match self {
            Self::Inner(p) => p.base.set_probe_spill_field_types(types),
            Self::Outer(p) => p.base.set_probe_spill_field_types(types),
        }
    }

    // glue: dispatch SetRestoredChunkForProbe
    pub fn set_restored_chunk_for_probe(
        &mut self,
        chk: &Chunk,
        ctx: &HashJoinCtxV2Core,
        ht: &HashTableV2,
        tag_helper: &TagPtrHelper,
        spilled_partitions: &[bool],
    ) -> Result<(), Error> {
        match self {
            Self::Inner(p) => {
                p.base
                    .set_restored_chunk_for_probe(chk, ctx, ht, tag_helper, spilled_partitions)
            }
            Self::Outer(p) => {
                p.set_restored_chunk_for_probe(chk, ctx, ht, tag_helper, spilled_partitions)
            }
        }
    }

    // glue: drain full probe spill chunks staged during SetChunkForProbe / SetRestoredChunkForProbe
    pub fn take_pending_spill_chunks(&mut self) -> Vec<(usize, Chunk)> {
        match self {
            Self::Inner(p) => p.base.take_pending_spill_chunks(),
            Self::Outer(p) => p.base.take_pending_spill_chunks(),
        }
    }

    // glue: recycle flushed probe spill chunk
    pub fn recycle_spill_chunk(&mut self, chk: Chunk) {
        match self {
            Self::Inner(p) => p.base.recycle_spill_chunk(chk),
            Self::Outer(p) => p.base.recycle_spill_chunk(chk),
        }
    }

    // glue: dispatch SpillRemainingProbeChunks
    pub fn spill_remaining_probe_chunks(&mut self) -> Vec<(usize, Chunk)> {
        match self {
            Self::Inner(p) => p.base.spill_remaining_probe_chunks(),
            Self::Outer(p) => p.base.spill_remaining_probe_chunks(),
        }
    }
}
