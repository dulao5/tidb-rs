//! go-file: pkg/executor/join/inner_join_probe.go
//!
//! Inner join probe implementation for Hash Join v2 (block D12.6 Slice S2;
//! spec `specs/D12.6-hash-join/v2-spec.md` §4.3 & §5.2).

use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_expression::chunk_executor::vectorized_filter;
use tidb_expression::context::EvalContext;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_memory::sqlkiller::SqlKiller;

use super::base_join_probe::{BaseJoinProbe, check_sql_killer, is_key_matched};
use super::hash_join_v2_core::HashJoinCtxV2Core;
use super::hash_table_v2::HashTableV2;
use super::join_row_table::get_next_row_address;
use super::tagged_ptr::TagPtrHelper;

/// Inner join probe state machine for Hash Join v2.
pub struct InnerJoinProbe {
    pub base: BaseJoinProbe,
}

impl InnerJoinProbe {
    /// Probes the current probe chunk into `out_chk`, advancing `current_probe_row` and chain
    /// cursors until either `out_chk` reaches `required_rows` or the chunk finishes.
    ///
    /// On `Err`, `in_complete_chunk` is restored, and callers must discard or `reset()` `out_chk`
    /// (matching Go `hash_join_v2.go`).
    // go: innerJoinProbe.Probe L2 (pure sync Core; explicit out_chk and borrowed Core refs per Rule 14)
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
            let res =
                self.probe_inner_loop(&mut tmp, remain_cap, true, ctx, ht, tag_helper, killer);
            let final_res = match res {
                Ok(()) => {
                    if tmp.num_rows() > 0 {
                        self.base.selected.clear();
                        match vectorized_filter(
                            eval_ctx,
                            eval_state,
                            rpn,
                            ctx.enable_vectorized_expression,
                            &ctx.other_condition,
                            &mut tmp,
                            std::mem::take(&mut self.base.selected),
                        ) {
                            Ok(sel) => {
                                self.base.selected = sel;
                                self.base
                                    .build_result_after_other_condition(out_chk, &tmp, ht, ctx);
                                Ok(())
                            }
                            Err(err) => Err(err),
                        }
                    } else {
                        Ok(())
                    }
                }
                Err(err) => Err(err),
            };
            tmp.set_in_complete_chunk(prev_incomplete);
            self.base.tmp_chk = Some(tmp);
            final_res
        } else {
            let prev_incomplete = out_chk.is_in_complete_chunk();
            out_chk.set_num_virtual_rows(out_chk.num_rows());
            out_chk.set_in_complete_chunk(true);
            let res =
                self.probe_inner_loop(out_chk, remain_cap, false, ctx, ht, tag_helper, killer);
            out_chk.set_in_complete_chunk(prev_incomplete);
            res
        }
    }

    // glue: shared inner-probe chain traversal loop for normal and other_condition paths
    #[allow(clippy::too_many_arguments)]
    fn probe_inner_loop(
        &mut self,
        joined_chk: &mut Chunk,
        mut remain_cap: usize,
        has_other_condition: bool,
        ctx: &HashJoinCtxV2Core,
        ht: &HashTableV2,
        tag_helper: &TagPtrHelper,
        killer: &SqlKiller,
    ) -> Result<(), Error> {
        let meta = &ctx.hash_table_meta;
        let stride = meta.row_stride();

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
        Ok(())
    }

    /// Inner join never scans unmatched build rows after probe completes.
    // go: innerJoinProbe.NeedScanRowTable L1
    #[inline]
    pub const fn need_scan_row_table(&self) -> bool {
        false
    }

    /// Unreachable for inner join.
    // go: innerJoinProbe.ScanRowTable L1
    pub fn scan_row_table(&mut self) -> Result<(), Error> {
        panic!("should not reach here")
    }

    /// Unreachable for inner join.
    // go: innerJoinProbe.InitForScanRowTable L1
    pub fn init_for_scan_row_table(&mut self) {
        panic!("should not reach here")
    }

    /// Unreachable for inner join.
    // go: innerJoinProbe.IsScanRowTableDone L1
    pub fn is_scan_row_table_done(&self) -> bool {
        panic!("should not reach here")
    }
}
