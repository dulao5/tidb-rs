//! go-file: pkg/executor/aggregate/agg_hash_partial_worker.go
//!
//! The synchronous core of `HashAggPartialWorker` (N6; spec
//! `specs/exceptions/N6-hashagg/spec.md` §4.2–§4.3): the group-key computation and the update
//! of the partial results of one input chunk, generic over the [`GroupTable`]. The worker
//! (`agg_hash_partial_worker.rs`) keeps the channels, the input chunk, error reporting and
//! stats; [`HashAggPartialCore`] dispatches to the statement's kernel once per chunk.
//!
//! Mapping differences from Go (D12.3 spec §4):
//! - `partialResultsBuffer` stores each row's `final_worker_idx` (`Vec<usize>`) and its group
//!   id instead of raw pointers into `partialResultsMap`; `updatePartialResult` reads
//!   `partialResultsMap[final_worker_idx]` with them (L1: the key bytes, as before).
//! - Memory accounting uses A1 `TrackedAlloc` + `mem_tracker.checkpoint()?` (spec §4.6).

use tidb_chunk::chunk::Chunk;
use tidb_expression::ExprRef;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_sessionctx::exprctx::EvalContextRef;

use crate::exec::ExecCtx;

use super::super::agg_hash_executor::nil_agg_func;
use super::kernel::{KernelParts, Partitions};
use super::{AggCtx, CoreErr, GroupTable, KernelTable, KeyBuffer};

/// The algorithm state of one partial worker: one group table per final worker, and the
/// per-chunk scratch buffers.
pub(crate) struct HashAggPartialCore {
    pub(crate) eval_ctx: EvalContextRef,
    pub(crate) enable_vectorized_expression: bool,

    /// Per-row target final-worker index computed by `get_partial_results_of_each_row`.
    pub(crate) partial_results_buffer: Vec<usize>,
    pub(crate) partial_result_num_in_row: usize,

    /// One group table per final worker, of the statement's kernel.
    pub(crate) partial_results_map: Partitions,

    pub(crate) group_by_items: Vec<ExprRef>,
    /// The group keys of the L1 and compare kernels (the flat kernel's are in its
    /// [`Partitions`] variant).
    pub(crate) group_key_buf: Vec<Vec<u8>>,
    pub(crate) eval_state: EvalState,
    pub(crate) rpn: RpnState,
}

/// What the generic update reads besides the tables and the keys.
struct Scratch<'a> {
    eval_ctx: &'a EvalContextRef,
    enable_vectorized_expression: bool,
    partial_results_buffer: &'a mut Vec<usize>,
    partial_result_num_in_row: usize,
    group_by_items: &'a [ExprRef],
    eval_state: &'a EvalState,
    rpn: &'a mut RpnState,
}

/// If the group key has appeared before, reuse its partial result; otherwise allocate empty
/// partial results in the target final worker's table.
// go: HashAggPartialWorker.getPartialResultsOfEachRow L2 (generic over the group table: one hash, the kernel's partition and one lookup per row; A1 TrackedAlloc checkpoint; returns Result for nil AggFunc/quota; stores target final-worker indices and group ids)
#[inline(always)]
fn get_partial_results_of_each_row<T: GroupTable>(
    p: &mut KernelParts<T>,
    keys: &T::KeyBuf,
    partial_results_buffer: &mut Vec<usize>,
    partial_result_num_in_row: usize,
    agg: &AggCtx<'_>,
    final_concurrency: usize,
) -> Result<(), CoreErr> {
    let num_rows = keys.num_keys();
    partial_results_buffer.clear();
    p.gids.clear();

    let mut any_new = false;
    for i in 0..num_rows {
        let key = keys.key(i);
        let hash = T::hash_key(&p.ctx, key);
        let final_worker_idx = T::partition(key, hash, final_concurrency);
        partial_results_buffer.push(final_worker_idx);

        let table = &mut p.tables[final_worker_idx];
        let (gid, new) = table
            .find_or_insert_new(key, hash, agg.agg_funcs, partial_result_num_in_row)
            .map_err(CoreErr::Regular)?;
        if T::CHECKS {
            table
                .check_lookup(&p.ctx, key, i, p.batch)
                .map_err(CoreErr::Regular)?;
        }
        p.gids.push(gid);
        any_new |= new;
    }

    if any_new {
        agg.alloc.flush();
        agg.mem_tracker.checkpoint().map_err(CoreErr::MemQuota)?;
    }
    if T::CHECKS {
        T::check_partitions(&p.tables, &p.ctx, p.batch).map_err(CoreErr::Regular)?;
    }
    Ok(())
}

// go: HashAggPartialWorker.updatePartialResult L2 (generic over the group table and its key buffer; A1 TrackedAlloc checkpoint; no failpoints)
fn update_partial_result<T: GroupTable>(
    s: Scratch<'_>,
    p: &mut KernelParts<T>,
    keys: &mut T::KeyBuf,
    ctx: &ExecCtx,
    chk: &Chunk,
    agg: &AggCtx<'_>,
    final_concurrency: usize,
) -> Result<(), CoreErr> {
    let _old_mem = keys.go_mem_usage();
    let loc = ctx.stmt.time_zone();
    let err_ctx = ctx.stmt.err_ctx();
    let gk_res = keys.encode(
        &**s.eval_ctx,
        &err_ctx,
        &loc,
        s.enable_vectorized_expression,
        s.eval_state,
        s.rpn,
        chk,
        s.group_by_items,
    );
    match gk_res {
        Ok(()) => {
            let _new_mem = keys.go_mem_usage();
            agg.mem_tracker.checkpoint().map_err(CoreErr::MemQuota)?;
        }
        Err(err) => {
            agg.mem_tracker.checkpoint().map_err(CoreErr::MemQuota)?;
            return Err(CoreErr::Regular(err));
        }
    }
    p.batch += 1;

    get_partial_results_of_each_row(
        p,
        keys,
        s.partial_results_buffer,
        s.partial_result_num_in_row,
        agg,
        final_concurrency,
    )?;

    let num_rows = chk.num_rows();
    let eval_ctx = &**s.eval_ctx;
    for i in 0..num_rows {
        let final_worker_idx = s.partial_results_buffer[i];
        let key = keys.key(i);
        let partial_result = p.tables[final_worker_idx].results_mut(p.gids[i], key);
        let rows = [chk.get_row(i)];
        for (j, af) in agg.agg_funcs.iter().enumerate() {
            nil_agg_func(af)
                .map_err(CoreErr::Regular)?
                .update_partial_result(eval_ctx, s.eval_state, &rows, &mut partial_result[j])
                .map_err(CoreErr::Regular)?;
        }
    }

    agg.alloc.flush();
    agg.mem_tracker.checkpoint().map_err(CoreErr::MemQuota)
}

impl HashAggPartialCore {
    /// `updatePartialResult` of one chunk with the statement's kernel (one dispatch per chunk).
    // glue: N6 step 2 (kernel dispatch of updatePartialResult)
    pub(crate) fn update_partial_result(
        &mut self,
        ctx: &ExecCtx,
        chk: &Chunk,
        agg: &AggCtx<'_>,
        final_concurrency: usize,
    ) -> Result<(), CoreErr> {
        let s = Scratch {
            eval_ctx: &self.eval_ctx,
            enable_vectorized_expression: self.enable_vectorized_expression,
            partial_results_buffer: &mut self.partial_results_buffer,
            partial_result_num_in_row: self.partial_result_num_in_row,
            group_by_items: &self.group_by_items,
            eval_state: &self.eval_state,
            rpn: &mut self.rpn,
        };
        match &mut self.partial_results_map {
            Partitions::Faithful(p) => update_partial_result(
                s,
                p,
                &mut self.group_key_buf,
                ctx,
                chk,
                agg,
                final_concurrency,
            ),
            Partitions::Flat(p, keys) => {
                update_partial_result(s, p, keys, ctx, chk, agg, final_concurrency)
            }
            Partitions::Compare(p) => update_partial_result(
                s,
                p,
                &mut self.group_key_buf,
                ctx,
                chk,
                agg,
                final_concurrency,
            ),
        }
    }

    /// Moves the group tables out for `shuffleIntermData` (one per final worker).
    // glue: N6 step 1 (Rule 14 split: hands the partitions to shuffleIntermData)
    pub(crate) fn take_partitions(&mut self) -> Vec<KernelTable> {
        self.partial_results_map.take()
    }
}
