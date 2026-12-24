//! go-file: pkg/executor/join/outer_join_probe.go
//!
//! Left and right outer join probe implementation for Hash Join v2 (block D12.6 Slice S2;
//! `SetRestoredChunkForProbe` lands in S5; spec `specs/D12.6-hash-join/v2-spec.md` §4.3, §4.6,
//! §5.2).

use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::chunk_util::{copy_selected_rows, copy_selected_rows_with_row_id_func};
use tidb_expression::chunk_executor::vectorized_filter;
use tidb_expression::context::EvalContext;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_memory::sqlkiller::SqlKiller;
use tidb_types::context::Context as TypeContext;

use super::base_join_probe::{BaseJoinProbe, check_sql_killer, is_key_matched};
use super::hash_join_v2_core::HashJoinCtxV2Core;
use super::hash_table_v2::{HashTableV2, RowIterCursor};
use super::join_row_table::get_next_row_address;
use super::tagged_ptr::{RowRef, TagPtrHelper};

/// Left / right outer join probe state machine for Hash Join v2.
pub struct OuterJoinProbe {
    pub base: BaseJoinProbe,
    /// `true` when the outer (all-fetched) side is built into the hash table; `false` when the
    /// inner (NULL-padded) side is built into the hash table.
    pub is_outer_side_build: bool,
    /// Indexed by logical probe row index when `!is_outer_side_build`.
    pub is_not_matched_rows: Vec<bool>,
    /// Lifetime-free row-table cursor used during post-probe unmatched build scan when
    /// `is_outer_side_build` is true.
    pub row_iter: Option<RowIterCursor>,
    /// Build / probe output column projections and offsets inside the final result chunk.
    pub build_col_used: Vec<usize>,
    pub build_col_offset_in_result_chk: usize,
    pub probe_col_used: Vec<usize>,
    pub probe_col_offset_in_result_chk: usize,
}

/// Constructs an [`OuterJoinProbe`] matching Go `newOuterJoinProbe`.
// go: newOuterJoinProbe L1
pub fn new_outer_join_probe(
    base: BaseJoinProbe,
    is_outer_side_build: bool,
    is_right_side_build: bool,
) -> OuterJoinProbe {
    let (
        build_col_used,
        build_col_offset_in_result_chk,
        probe_col_used,
        probe_col_offset_in_result_chk,
    ) = if is_right_side_build {
        (
            base.r_used.clone(),
            base.l_used.len(),
            base.l_used.clone(),
            0,
        )
    } else {
        (
            base.l_used.clone(),
            0,
            base.r_used.clone(),
            base.l_used.len(),
        )
    };
    OuterJoinProbe {
        base,
        is_outer_side_build,
        is_not_matched_rows: Vec::new(),
        row_iter: None,
        build_col_used,
        build_col_offset_in_result_chk,
        probe_col_used,
        probe_col_offset_in_result_chk,
    }
}

impl OuterJoinProbe {
    /// Initializes `is_not_matched_rows` for the newly loaded probe chunk, clearing entries that
    /// belong to spilled partitions (so they are not emitted as unmatched in this round).
    // go: outerJoinProbe.prepareIsNotMatchedRows L1
    pub fn prepare_is_not_matched_rows(&mut self) {
        if !self.is_outer_side_build {
            self.is_not_matched_rows.clear();
            self.is_not_matched_rows.resize(self.base.chunk_rows, true);
            for &spilled_idx in &self.base.spilled_idx {
                self.is_not_matched_rows[spilled_idx] = false;
            }
        }
    }

    /// Loads a new probe chunk and initializes outer-join unmatched-row tracking.
    // go: outerJoinProbe.SetChunkForProbe L1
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
        self.base.set_chunk_for_probe(
            chk,
            type_ctx,
            eval_ctx,
            eval_state,
            rpn,
            ctx,
            ht,
            tag_helper,
            spilled_partitions,
        )?;
        self.prepare_is_not_matched_rows();
        // Ruling R114 (#1564): overrides Go base_join_probe.go:175-181 defer when the probe side
        // is the outer side (e.g. LeftOuterJoin with right build) and all partitions spilled in
        // Round 0 — NULL-key or probe-filtered rows were NOT spilled and must still run through
        // `probe_for_inner_side_build` to emit `(probe_row, NULLs)`.
        if !self.is_outer_side_build && self.base.spilled_idx.len() < self.base.chunk_rows {
            self.base.current_probe_row = 0;
        }
        Ok(())
    }

    /// Loads a restored probe chunk and initializes outer-join unmatched-row tracking
    /// (Go `outerJoinProbe.SetRestoredChunkForProbe`).
    // go: outerJoinProbe.SetRestoredChunkForProbe L1
    pub fn set_restored_chunk_for_probe(
        &mut self,
        chk: &Chunk,
        ctx: &HashJoinCtxV2Core,
        ht: &HashTableV2,
        tag_helper: &TagPtrHelper,
        spilled_partitions: &[bool],
    ) -> Result<(), Error> {
        self.base
            .set_restored_chunk_for_probe(chk, ctx, ht, tag_helper, spilled_partitions)?;
        self.prepare_is_not_matched_rows();
        Ok(())
    }

    /// Returns true when the outer side is on the build side and unmatched build rows must be
    /// scanned after probing finishes.
    // go: outerJoinProbe.NeedScanRowTable L1
    #[inline]
    pub const fn need_scan_row_table(&self) -> bool {
        self.is_outer_side_build
    }

    /// Returns true once this worker's assigned row-table slice has been completely scanned.
    // go: outerJoinProbe.IsScanRowTableDone L1
    #[inline]
    pub fn is_scan_row_table_done(&self) -> bool {
        if !self.is_outer_side_build {
            panic!("should not reach here");
        }
        self.row_iter
            .as_ref()
            .expect("is_scan_row_table_done before init")
            .is_end()
    }

    /// Partitions the hash table's total row count evenly across `concurrency` workers and
    /// initializes this worker's [`RowIterCursor`].
    // go: outerJoinProbe.InitForScanRowTable L1
    pub fn init_for_scan_row_table(&mut self, ht: &HashTableV2, concurrency: usize) {
        if !self.is_outer_side_build {
            panic!("should not reach here");
        }
        assert!(
            concurrency > 0 && self.base.work_id < concurrency,
            "invalid scan concurrency {} for work_id {}",
            concurrency,
            self.base.work_id
        );
        let total_row_count = ht.total_row_count();
        let conc = concurrency as u64;
        let work_id = self.base.work_id as u64;
        let avg_row_per_worker = total_row_count / conc;
        let start_index = work_id * avg_row_per_worker;
        let mut end_index = (work_id + 1) * avg_row_per_worker;
        if work_id == conc - 1 {
            end_index = total_row_count;
        }
        if end_index > total_row_count {
            end_index = total_row_count;
        }
        self.row_iter = Some(ht.create_row_iter_cursor(start_index, end_index));
    }

    /// Emits unmatched outer-build rows with NULL probe columns into `out_chk`.
    ///
    /// On `Err` (e.g. `SqlKiller` cancellation), `in_complete_chunk` is restored, but build
    /// columns may have been partially flushed ahead of probe columns; callers must discard or
    /// `reset()` `out_chk` (matching Go `hash_join_v2.go`).
    // go: outerJoinProbe.ScanRowTable L2 (uses lifetime-free RowIterCursor + independent atomic used bitmap; maintains in_complete_chunk around build/probe column appends so num_virtual_rows stays consistent)
    pub fn scan_row_table(
        &mut self,
        out_chk: &mut Chunk,
        ht: &HashTableV2,
        ctx: &HashJoinCtxV2Core,
        killer: &SqlKiller,
    ) -> Result<(), Error> {
        if !self.is_outer_side_build {
            panic!("should not reach here");
        }
        if out_chk.is_full() {
            return Ok(());
        }
        if self.row_iter.is_none() {
            panic!("scanRowTable before init");
        }
        self.base.next_cached_build_row_index = 0;
        let meta = &ctx.hash_table_meta;
        let mut inserted_rows = 0usize;
        let remain_cap = out_chk.required_rows().saturating_sub(out_chk.num_rows());

        let prev_incomplete = out_chk.is_in_complete_chunk();
        out_chk.set_num_virtual_rows(out_chk.num_rows());
        out_chk.set_in_complete_chunk(true);

        let res = (|| -> Result<(), Error> {
            while inserted_rows < remain_cap {
                let Some(cursor) = self.row_iter.as_mut() else {
                    break;
                };
                if cursor.is_end() {
                    break;
                }
                let (part_idx, seg, row_idx) = cursor.current_seg_and_row(ht);
                let is_used = meta.is_current_row_used(seg, row_idx);
                let (_, seg_idx, _) = cursor.current_location();
                cursor.next_row(ht);

                if !is_used {
                    let row_ref = RowRef::from_location(seg_idx, row_idx);
                    self.base.append_build_row_to_cached_build_rows_v1(
                        0, part_idx, row_ref, out_chk, 0, false, ht, ctx,
                    );
                    inserted_rows += 1;
                }
            }

            check_sql_killer(killer)?;
            if self.base.next_cached_build_row_index > 0 {
                self.base
                    .batch_construct_build_rows(out_chk, 0, false, ht, ctx);
            }
            for index in 0..self.probe_col_used.len() {
                out_chk
                    .column_mut(index + self.probe_col_offset_in_result_chk)
                    .append_n_nulls(inserted_rows);
            }
            Ok(())
        })();

        out_chk.set_in_complete_chunk(prev_incomplete);
        res
    }

    /// Materializes rows that satisfied `other_condition` (`self.base.selected`) into `out_chk`
    /// and clears `is_not_matched_rows[probe_row_index]` for each surviving row.
    // go: outerJoinProbe.buildResultForMatchedRowsAfterOtherCondition L1
    pub fn build_result_for_matched_rows_after_other_condition(
        &mut self,
        out_chk: &mut Chunk,
        joined_chk: &Chunk,
        ht: &HashTableV2,
        ctx: &HashJoinCtxV2Core,
    ) {
        let probe_chk = self
            .base
            .current_chunk
            .as_ref()
            .expect("current_chunk must exist");
        let (probe_col_offset_in_joined, build_col_offset_in_joined) =
            if self.base.right_as_build_side {
                (0usize, probe_chk.num_cols())
            } else {
                (ctx.hash_table_meta.total_column_number, 0usize)
            };

        let row_count = out_chk.num_rows();
        for (index, &col_index) in self.probe_col_used.iter().enumerate() {
            let dst_col = out_chk.column_mut(self.probe_col_offset_in_result_chk + index);
            let joined_col = joined_chk.column(col_index + probe_col_offset_in_joined);
            if joined_col.rows() > 0 {
                copy_selected_rows(dst_col, joined_col, &self.base.selected);
            } else {
                let src_col = probe_chk.column(col_index);
                copy_selected_rows_with_row_id_func(
                    dst_col,
                    src_col,
                    &self.base.selected,
                    0,
                    self.base.selected.len(),
                    |i| self.base.used_rows[self.base.row_index_infos[i].probe_row_index],
                );
            }
        }

        let mut has_remain_cols = false;
        for (index, &col_index) in self.build_col_used.iter().enumerate() {
            let dst_col = out_chk.column_mut(self.build_col_offset_in_result_chk + index);
            let src_col = joined_chk.column(build_col_offset_in_joined + col_index);
            if src_col.rows() > 0 {
                copy_selected_rows(dst_col, src_col, &self.base.selected);
            } else {
                has_remain_cols = true;
            }
        }

        if has_remain_cols {
            let start_col = ctx.hash_table_meta.column_count_needed_for_other_condition;
            self.base.next_cached_build_row_index = 0;
            let sel_len = self.base.selected.len();
            for i in 0..sel_len {
                if self.base.selected[i] {
                    let info = self.base.row_index_infos[i];
                    self.is_not_matched_rows[info.probe_row_index] = false;
                    self.base.append_build_row_to_cached_build_rows_v2(
                        info, out_chk, start_col, false, ht, ctx,
                    );
                }
            }
            if self.base.next_cached_build_row_index > 0 {
                self.base
                    .batch_construct_build_rows(out_chk, start_col, false, ht, ctx);
            }
        } else {
            for (i, &sel) in self.base.selected.iter().enumerate() {
                if sel {
                    self.is_not_matched_rows[self.base.row_index_infos[i].probe_row_index] = false;
                }
            }
        }

        let rows_added = self.base.selected.iter().filter(|&&s| s).count();
        out_chk.set_num_virtual_rows(row_count + rows_added);
    }

    /// Appends unmatched outer-probe rows in `[start_probe_row, current_probe_row)` with NULL
    /// build-side columns into `chk`.
    // go: outerJoinProbe.buildResultForNotMatchedRows L1
    pub fn build_result_for_not_matched_rows(&self, chk: &mut Chunk, start_probe_row: usize) {
        let prev_rows = chk.num_rows();
        let mut after_rows = prev_rows;
        let probe_chk = self
            .base
            .current_chunk
            .as_ref()
            .expect("current_chunk must exist");

        for (index, &col_index) in self.probe_col_used.iter().enumerate() {
            let dst_col = chk.column_mut(self.probe_col_offset_in_result_chk + index);
            let src_col = probe_chk.column(col_index);
            copy_selected_rows_with_row_id_func(
                dst_col,
                src_col,
                &self.is_not_matched_rows,
                start_probe_row,
                self.base.current_probe_row,
                |i| self.base.used_rows[i],
            );
            after_rows = dst_col.rows();
        }

        let mut null_rows = after_rows - prev_rows;
        if self.probe_col_used.is_empty() {
            for i in start_probe_row..self.base.current_probe_row {
                if self.is_not_matched_rows[i] {
                    null_rows += 1;
                }
            }
        }
        if null_rows > 0 {
            for index in 0..self.build_col_used.len() {
                chk.column_mut(self.build_col_offset_in_result_chk + index)
                    .append_n_nulls(null_rows);
            }
            chk.set_num_virtual_rows(prev_rows + null_rows);
        }
    }

    /// Outer-probe / inner-build path: decrements `remain_cap` on every loop iteration (outside
    /// `if/else`, matching Go `outer_join_probe.go:292`) so unmatched probe rows emitted at the end
    /// of the batch never exceed `required_rows` (`v2-spec.md` §4.6).
    // go: outerJoinProbe.probeForInnerSideBuild L1
    #[allow(clippy::too_many_arguments)]
    fn probe_for_inner_side_build(
        &mut self,
        out_chk: &mut Chunk,
        mut tmp_chk: Option<&mut Chunk>,
        mut remain_cap: usize,
        eval_ctx: &dyn EvalContext,
        eval_state: &EvalState,
        rpn: &mut RpnState,
        ctx: &HashJoinCtxV2Core,
        ht: &HashTableV2,
        tag_helper: &TagPtrHelper,
        killer: &SqlKiller,
    ) -> Result<(), Error> {
        let meta = &ctx.hash_table_meta;
        let stride = meta.row_stride();
        let start_probe_row = self.base.current_probe_row;
        let has_other_condition = ctx.has_other_condition();

        {
            let joined_chk: &mut Chunk = match tmp_chk.as_deref_mut() {
                Some(tmp) => tmp,
                None => out_chk,
            };

            while remain_cap > 0 && self.base.current_probe_row < self.base.chunk_rows {
                let cur_row = self.base.current_probe_row;
                let header = self.base.matched_rows_headers[cur_row];
                if !header.is_nil() {
                    let part_idx = self.base.matched_rows_part_idx[cur_row];
                    let candidate_ref = header.untagged();
                    let row_bytes = ht.tables[part_idx]
                        .as_ref()
                        .expect("subTable must exist during probe")
                        .get_row_slice_by_ref(candidate_ref, stride)
                        .expect("valid RowRef in hash chain");
                    let hash_val = self.base.matched_rows_hash_value[cur_row];
                    let next_ref = get_next_row_address(row_bytes, tag_helper, hash_val);
                    let matched = is_key_matched(
                        meta.key_mode,
                        &self.base.serialized_keys[cur_row],
                        row_bytes,
                        meta,
                    );
                    if matched {
                        self.base.append_build_row_to_cached_build_rows_v1(
                            cur_row,
                            part_idx,
                            candidate_ref,
                            joined_chk,
                            0,
                            has_other_condition,
                            ht,
                            ctx,
                        );
                        if !has_other_condition {
                            self.is_not_matched_rows[cur_row] = false;
                        }
                        self.base.matched_rows_for_current_probe_row += 1;
                    } else {
                        self.base.probe_collision += 1;
                    }
                    self.base.matched_rows_headers[cur_row] = next_ref;
                } else {
                    self.base.finish_lookup_current_probe_row();
                    self.base.current_probe_row += 1;
                }
                // Deliberately outside `if/else` (Go `outer_join_probe.go:292`) to reserve
                // capacity for unmatched rows emitted in `build_result_for_not_matched_rows`.
                remain_cap -= 1;
            }

            check_sql_killer(killer)?;
            self.base.finish_current_lookup_loop(joined_chk, ht, ctx);
        }

        if has_other_condition {
            let tmp = tmp_chk.expect("tmp_chk must exist when has_other_condition");
            if tmp.num_rows() > 0 {
                self.base.selected.clear();
                self.base.selected = vectorized_filter(
                    eval_ctx,
                    eval_state,
                    rpn,
                    ctx.enable_vectorized_expression,
                    &ctx.other_condition,
                    tmp,
                    std::mem::take(&mut self.base.selected),
                )?;
                self.build_result_for_matched_rows_after_other_condition(out_chk, tmp, ht, ctx);
            }
            self.build_result_for_not_matched_rows(out_chk, start_probe_row);
        } else {
            self.build_result_for_not_matched_rows(out_chk, start_probe_row);
        }
        Ok(())
    }

    /// Inner-probe / outer-build path: marks matched build rows in the per-segment atomic `used`
    /// bitmap (either immediately when `!has_other_condition` or after `other_condition` passes).
    // go: outerJoinProbe.probeForOuterSideBuild L2 (marks independent per-segment atomic used bitmap instead of unsafe null_map CAS)
    #[allow(clippy::too_many_arguments)]
    fn probe_for_outer_side_build(
        &mut self,
        out_chk: &mut Chunk,
        mut tmp_chk: Option<&mut Chunk>,
        mut remain_cap: usize,
        eval_ctx: &dyn EvalContext,
        eval_state: &EvalState,
        rpn: &mut RpnState,
        ctx: &HashJoinCtxV2Core,
        ht: &HashTableV2,
        tag_helper: &TagPtrHelper,
        killer: &SqlKiller,
    ) -> Result<(), Error> {
        let meta = &ctx.hash_table_meta;
        let stride = meta.row_stride();
        let has_other_condition = ctx.has_other_condition();

        {
            let joined_chk: &mut Chunk = match tmp_chk.as_deref_mut() {
                Some(tmp) => tmp,
                None => out_chk,
            };

            while remain_cap > 0 && self.base.current_probe_row < self.base.chunk_rows {
                let cur_row = self.base.current_probe_row;
                let header = self.base.matched_rows_headers[cur_row];
                if !header.is_nil() {
                    let part_idx = self.base.matched_rows_part_idx[cur_row];
                    let candidate_ref = header.untagged();
                    let st = ht.tables[part_idx]
                        .as_ref()
                        .expect("subTable must exist during probe");
                    let (seg, row_idx) = st
                        .get_seg_and_row_by_ref(candidate_ref)
                        .expect("valid RowRef in hash chain");
                    let row_bytes = seg.get_row_slice_with_stride(row_idx, stride);
                    let hash_val = self.base.matched_rows_hash_value[cur_row];
                    let next_ref = get_next_row_address(row_bytes, tag_helper, hash_val);
                    let matched = is_key_matched(
                        meta.key_mode,
                        &self.base.serialized_keys[cur_row],
                        row_bytes,
                        meta,
                    );
                    if matched {
                        self.base.append_build_row_to_cached_build_rows_v1(
                            cur_row,
                            part_idx,
                            candidate_ref,
                            joined_chk,
                            0,
                            has_other_condition,
                            ht,
                            ctx,
                        );
                        if !has_other_condition {
                            meta.set_used_flag(seg, row_idx);
                        }
                        self.base.matched_rows_for_current_probe_row += 1;
                        remain_cap -= 1;
                    } else {
                        self.base.probe_collision += 1;
                    }
                    self.base.matched_rows_headers[cur_row] = next_ref;
                } else {
                    self.base.finish_lookup_current_probe_row();
                    self.base.current_probe_row += 1;
                }
            }

            check_sql_killer(killer)?;
            self.base.finish_current_lookup_loop(joined_chk, ht, ctx);
        }

        if has_other_condition {
            let tmp = tmp_chk.expect("tmp_chk must exist when has_other_condition");
            if tmp.num_rows() > 0 {
                self.base.selected.clear();
                self.base.selected = vectorized_filter(
                    eval_ctx,
                    eval_state,
                    rpn,
                    ctx.enable_vectorized_expression,
                    &ctx.other_condition,
                    tmp,
                    std::mem::take(&mut self.base.selected),
                )?;
                self.base
                    .build_result_after_other_condition(out_chk, tmp, ht, ctx);
                for (index, &selected) in self.base.selected.iter().enumerate() {
                    if selected {
                        let info = self.base.row_index_infos[index];
                        let st = ht.tables[info.partition_idx]
                            .as_ref()
                            .expect("subTable must exist during probe");
                        let (seg, row_idx) = st
                            .get_seg_and_row_by_ref(info.row_ref)
                            .expect("valid RowRef");
                        meta.set_used_flag(seg, row_idx);
                    }
                }
            }
        }
        Ok(())
    }

    /// Probes the current probe chunk into `out_chk`, dispatching to outer-build or inner-build
    /// logic while preserving `in_complete_chunk` invariants.
    ///
    /// On `Err`, callers must discard or `reset()` `out_chk` (matching Go `hash_join_v2.go`).
    // go: outerJoinProbe.Probe L2 (pure sync Core; explicit out_chk and borrowed Core refs per Rule 14)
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
        if out_chk.is_full() {
            return Ok(());
        }
        let has_other_condition = ctx.has_other_condition();
        let remain_cap = self.base.prepare_for_probe(out_chk, has_other_condition);
        if has_other_condition {
            let mut tmp = self
                .base
                .tmp_chk
                .take()
                .expect("tmp_chk must exist when has_other_condition is true");
            let prev_incomplete = tmp.is_in_complete_chunk();
            tmp.set_num_virtual_rows(tmp.num_rows());
            tmp.set_in_complete_chunk(true);
            let res = if self.is_outer_side_build {
                self.probe_for_outer_side_build(
                    out_chk,
                    Some(&mut tmp),
                    remain_cap,
                    eval_ctx,
                    eval_state,
                    rpn,
                    ctx,
                    ht,
                    tag_helper,
                    killer,
                )
            } else {
                self.probe_for_inner_side_build(
                    out_chk,
                    Some(&mut tmp),
                    remain_cap,
                    eval_ctx,
                    eval_state,
                    rpn,
                    ctx,
                    ht,
                    tag_helper,
                    killer,
                )
            };
            tmp.set_in_complete_chunk(prev_incomplete);
            self.base.tmp_chk = Some(tmp);
            res
        } else {
            let prev_incomplete = out_chk.is_in_complete_chunk();
            out_chk.set_num_virtual_rows(out_chk.num_rows());
            out_chk.set_in_complete_chunk(true);
            let res = if self.is_outer_side_build {
                self.probe_for_outer_side_build(
                    out_chk, None, remain_cap, eval_ctx, eval_state, rpn, ctx, ht, tag_helper,
                    killer,
                )
            } else {
                self.probe_for_inner_side_build(
                    out_chk, None, remain_cap, eval_ctx, eval_state, rpn, ctx, ht, tag_helper,
                    killer,
                )
            };
            out_chk.set_in_complete_chunk(prev_incomplete);
            res
        }
    }

    /// Resets transient probe state and clears the row-table scan cursor between restore rounds.
    // go: outerJoinProbe.ResetProbe L1
    pub fn reset_probe(&mut self, has_other_condition: bool) {
        self.row_iter = None;
        self.base.reset_probe(has_other_condition);
    }
}
