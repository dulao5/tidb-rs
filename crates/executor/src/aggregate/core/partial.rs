//! go-file: pkg/executor/aggregate/agg_hash_partial_worker.go
//!
//! The synchronous core of `HashAggPartialWorker` (N6 step 1, Rule 14 split; spec
//! `specs/exceptions/N6-hashagg/spec.md` §4.2): the group-key computation and the update of the
//! partial results of one input chunk, generic over the [`GroupTable`]. The worker
//! (`agg_hash_partial_worker.rs`) keeps the channels, the input chunk, error reporting and stats.
//!
//! Mapping differences from Go (D12.3 spec §4):
//! - `partialResultsBuffer` stores each row's `final_worker_idx` (`Vec<usize>`) instead of
//!   raw pointers into `partialResultsMap`; `updatePartialResult` indexes
//!   `partialResultsMap[final_worker_idx]` with the group key bytes without re-hashing.
//! - Memory accounting uses A1 `TrackedAlloc` + `mem_tracker.checkpoint()?` (spec §4.6).

use tidb_chunk::chunk::Chunk;
use tidb_expression::ExprRef;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_sessionctx::exprctx::EvalContextRef;

use crate::exec::ExecCtx;

use super::super::agg_hash_executor::nil_agg_func;
use super::super::agg_util::{get_group_key, get_group_key_mem_usage, murmur3_sum32};
use super::{AggCtx, CoreErr, GroupTable};

/// The algorithm state of one partial worker: one group table per final worker, and the
/// per-chunk scratch buffers.
pub(crate) struct HashAggPartialCore<T: GroupTable> {
    pub(crate) eval_ctx: EvalContextRef,
    pub(crate) enable_vectorized_expression: bool,

    /// Per-row target final-worker index computed by `get_partial_results_of_each_row`.
    pub(crate) partial_results_buffer: Vec<usize>,
    pub(crate) partial_result_num_in_row: usize,

    /// One group table per final worker.
    pub(crate) partial_results_map: Vec<T>,

    pub(crate) group_by_items: Vec<ExprRef>,
    pub(crate) group_key_buf: Vec<Vec<u8>>,
    pub(crate) eval_state: EvalState,
    pub(crate) rpn: RpnState,
}

impl<T: GroupTable> HashAggPartialCore<T> {
    /// If the group key has appeared before, reuse its partial result; otherwise allocate
    /// empty partial results in the target final worker's map.
    // go: HashAggPartialWorker.getPartialResultsOfEachRow L2 (A1 TrackedAlloc checkpoint; returns Result for nil AggFunc/quota; stores target final-worker indices)
    fn get_partial_results_of_each_row(
        &mut self,
        agg: &AggCtx<'_>,
        final_concurrency: usize,
    ) -> Result<(), CoreErr> {
        let num_rows = self.group_key_buf.len();
        self.partial_results_buffer.clear();

        let mut any_new = false;
        for i in 0..num_rows {
            let key = self.group_key_buf[i].as_slice();
            let final_worker_idx =
                (murmur3_sum32(key) as isize % final_concurrency as isize) as usize;
            self.partial_results_buffer.push(final_worker_idx);

            if self.partial_results_map[final_worker_idx].contains(key) {
                continue;
            }

            any_new = true;
            self.partial_results_map[final_worker_idx]
                .insert_new_group(key, agg.agg_funcs, self.partial_result_num_in_row)
                .map_err(CoreErr::Regular)?;
        }

        if any_new {
            agg.alloc.flush();
            agg.mem_tracker.checkpoint().map_err(CoreErr::MemQuota)?;
        }
        Ok(())
    }

    // go: HashAggPartialWorker.updatePartialResult L2 (A1 TrackedAlloc checkpoint; no failpoints)
    pub(crate) fn update_partial_result(
        &mut self,
        ctx: &ExecCtx,
        chk: &Chunk,
        agg: &AggCtx<'_>,
        final_concurrency: usize,
    ) -> Result<(), CoreErr> {
        let _old_mem = get_group_key_mem_usage(&self.group_key_buf);
        let buf = std::mem::take(&mut self.group_key_buf);
        let loc = ctx.stmt.time_zone();
        let err_ctx = ctx.stmt.err_ctx();
        let gk_res = get_group_key(
            &*self.eval_ctx,
            &err_ctx,
            &loc,
            self.enable_vectorized_expression,
            &self.eval_state,
            &mut self.rpn,
            chk,
            buf,
            &self.group_by_items,
        );
        match gk_res {
            Ok(gk) => {
                self.group_key_buf = gk;
                let _new_mem = get_group_key_mem_usage(&self.group_key_buf);
                agg.mem_tracker.checkpoint().map_err(CoreErr::MemQuota)?;
            }
            Err(err) => {
                agg.mem_tracker.checkpoint().map_err(CoreErr::MemQuota)?;
                return Err(CoreErr::Regular(err));
            }
        }

        self.get_partial_results_of_each_row(agg, final_concurrency)?;

        let num_rows = chk.num_rows();
        let eval_ctx = &*self.eval_ctx;
        for i in 0..num_rows {
            let final_worker_idx = self.partial_results_buffer[i];
            let key = self.group_key_buf[i].as_slice();
            let partial_result = self.partial_results_map[final_worker_idx]
                .get_mut(key)
                .expect("get_partial_results_of_each_row inserted key");
            let rows = [chk.get_row(i)];
            for (j, af) in agg.agg_funcs.iter().enumerate() {
                nil_agg_func(af)
                    .map_err(CoreErr::Regular)?
                    .update_partial_result(
                        eval_ctx,
                        &self.eval_state,
                        &rows,
                        &mut partial_result[j],
                    )
                    .map_err(CoreErr::Regular)?;
            }
        }

        agg.alloc.flush();
        agg.mem_tracker.checkpoint().map_err(CoreErr::MemQuota)
    }

    /// Moves the group tables out for `shuffleIntermData` (one per final worker).
    // glue: N6 step 1 (Rule 14 split: hands the partitions to shuffleIntermData)
    pub(crate) fn take_partitions(&mut self) -> Vec<T> {
        std::mem::take(&mut self.partial_results_map)
    }
}
