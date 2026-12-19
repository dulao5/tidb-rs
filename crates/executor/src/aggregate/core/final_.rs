//! The synchronous core of `HashAggFinalWorker` (N6; spec
//! `specs/exceptions/N6-hashagg/spec.md` §4.2–§4.3): the result table, the merge of one input
//! table and the emission of the final results, as budgeted steps of the [`GroupTable`].
//!
//! The worker (`agg_hash_final_worker.rs`) drives the steps: it awaits `CheckpointStride`
//! between two steps (N3 cooperative yield and KILL check, M-KILL), sends full result chunks,
//! and keeps the memory checkpoint of `mergeInputIntoResultMap`. A step never awaits, so the
//! core stays synchronous. Each step dispatches to the statement's kernel once.

use std::sync::Arc;

use tidb_base::Error;
use tidb_chunk::ColAlloc;
use tidb_chunk::chunk::Chunk;
use tidb_expression::context::EvalContext;

use crate::aggfuncs::{AggFunc, PartialResult};

use super::super::agg_hash_executor::nil_agg_func;
use super::compare::CompareGroupTable;
use super::faithful::FaithfulGroupTable;
use super::flat::FlatGroupTable;
use super::{GroupTable, KernelCtx, KernelTable};

/// The groups of an input table being merged, of the statement's kernel.
pub(crate) enum MergeSrc {
    Faithful(<FaithfulGroupTable as GroupTable>::MergeSrc),
    Flat(<FlatGroupTable as GroupTable>::MergeSrc),
    Compare(<CompareGroupTable as GroupTable>::MergeSrc),
}

impl MergeSrc {
    /// The groups not merged yet.
    // glue: N6 step 2 (kernel dispatch)
    pub(crate) fn len(&self) -> usize {
        match self {
            MergeSrc::Faithful(s) => FaithfulGroupTable::merge_src_len(s),
            MergeSrc::Flat(s) => FlatGroupTable::merge_src_len(s),
            MergeSrc::Compare(s) => CompareGroupTable::merge_src_len(s),
        }
    }
}

/// The groups of the result table being emitted, of the statement's kernel.
pub(crate) enum EmitSrc {
    Faithful(<FaithfulGroupTable as GroupTable>::EmitSrc),
    Flat(<FlatGroupTable as GroupTable>::EmitSrc),
    Compare(<CompareGroupTable as GroupTable>::EmitSrc),
}

impl EmitSrc {
    /// The groups not emitted yet.
    // glue: N6 step 2 (kernel dispatch)
    pub(crate) fn len(&self) -> usize {
        match self {
            EmitSrc::Faithful(s) => FaithfulGroupTable::emit_src_len(s),
            EmitSrc::Flat(s) => FlatGroupTable::emit_src_len(s),
            EmitSrc::Compare(s) => CompareGroupTable::emit_src_len(s),
        }
    }
}

/// The algorithm state of one final worker: the table its inputs are merged into.
pub(crate) struct HashAggFinalCore {
    pub(crate) partial_result_map: KernelTable,
}

/// Merges at most `budget` groups of `src` into `dst` (`MergePartialResult` of each function
/// for a group `dst` has).
// glue: N6 step 1 (Rule 14 split: budgeted merge loop of HashAggFinalWorker.mergeInputIntoResultMap)
fn merge_step_in<T: GroupTable>(
    dst: &mut T,
    src: &mut T::MergeSrc,
    budget: usize,
    agg_funcs: &[Option<Arc<dyn AggFunc>>],
    eval_ctx: &dyn EvalContext,
) -> Result<usize, Error> {
    dst.merge_step(src, budget, |value, dst_val| {
        for (j, af) in agg_funcs.iter().enumerate() {
            nil_agg_func(af)?.merge_partial_result(eval_ctx, &mut value[j], &mut dst_val[j])?;
        }
        Ok(())
    })
}

/// Appends the final results of at most `budget` groups of `src` to `result`.
// glue: N6 step 1 (Rule 14 split: budgeted emit loop of HashAggFinalWorker.generateResultAndSend)
fn emit_step_in<T: GroupTable>(
    src: &mut T::EmitSrc,
    result: &mut Chunk,
    budget: usize,
    agg_funcs: &[Option<Arc<dyn AggFunc>>],
    eval_ctx: &dyn EvalContext,
) -> Result<(usize, bool), Error> {
    T::emit_step(src, budget, |results: &mut [PartialResult]| {
        for (j, af) in agg_funcs.iter().enumerate() {
            let f = nil_agg_func(af)?;
            f.append_final_result2_chunk(eval_ctx, &mut results[j], result)?;
        }

        if agg_funcs.is_empty() {
            result.set_num_virtual_rows(result.num_rows() + 1);
        }

        Ok(result.is_full())
    })
}

impl HashAggFinalCore {
    /// A final worker's empty result table of the statement's kernel.
    // glue: N6 step 2 (final worker core of the statement's kernel)
    pub(crate) fn new_in(alloc: ColAlloc, kernel: &KernelCtx) -> Self {
        if let KernelCtx::Compare(c) = kernel {
            c.register_final_worker();
        }
        HashAggFinalCore {
            partial_result_map: KernelTable::new_in(alloc, kernel),
        }
    }

    /// Starts merging `input`: returns its groups to pass to [`Self::merge_step`], or `None`
    /// when a fast path already finished the merge (no group iterated, no flush, no
    /// checkpoint).
    // glue: N6 step 1 (Rule 14 split: fast paths of HashAggFinalWorker.mergeInputIntoResultMap)
    pub(crate) fn begin_merge(&mut self, input: KernelTable) -> Option<MergeSrc> {
        fn begin<T: GroupTable>(dst: &mut T, input: T) -> Option<T::MergeSrc> {
            // Fast path: skip iterating, flushing, and checkpointing empty partition maps.
            // (This also originally avoided a hashbrown 0.17.1 allocator leak on
            // zero-capacity `HashMap::into_iter()`, which is fixed at the root by bumping
            // hashbrown to 0.17.2.)
            if input.is_empty() {
                return None;
            }
            // As w.partialResultMap is empty when we get the first input, directly assign it.
            if dst.is_empty() {
                *dst = input;
                return None;
            }
            Some(input.into_merge_src())
        }
        match (&mut self.partial_result_map, input) {
            (KernelTable::Faithful(d), KernelTable::Faithful(i)) => {
                begin(d, i).map(MergeSrc::Faithful)
            }
            (KernelTable::Flat(d), KernelTable::Flat(i)) => begin(d, i).map(MergeSrc::Flat),
            (KernelTable::Compare(d), KernelTable::Compare(i)) => {
                begin(d, i).map(MergeSrc::Compare)
            }
            _ => unreachable!("one kernel per statement"),
        }
    }

    /// Merges at most `budget` groups of `src` into the result table; returns how many.
    // glue: N6 step 2 (kernel dispatch of the budgeted merge loop)
    pub(crate) fn merge_step(
        &mut self,
        src: &mut MergeSrc,
        budget: usize,
        agg_funcs: &[Option<Arc<dyn AggFunc>>],
        eval_ctx: &dyn EvalContext,
    ) -> Result<usize, Error> {
        match (&mut self.partial_result_map, src) {
            (KernelTable::Faithful(d), MergeSrc::Faithful(s)) => {
                merge_step_in(d, s, budget, agg_funcs, eval_ctx)
            }
            (KernelTable::Flat(d), MergeSrc::Flat(s)) => {
                merge_step_in(d, s, budget, agg_funcs, eval_ctx)
            }
            (KernelTable::Compare(d), MergeSrc::Compare(s)) => {
                merge_step_in(d, s, budget, agg_funcs, eval_ctx)
            }
            _ => unreachable!("one kernel per statement"),
        }
    }

    /// Moves the groups of the result table out for [`Self::emit_step`], leaving an empty
    /// table in `alloc`, so partial results are freed as rows are emitted.
    // glue: N6 step 1 (Rule 14 split: drain of HashAggFinalWorker.generateResultAndSend)
    pub(crate) fn take_groups(&mut self, alloc: ColAlloc) -> EmitSrc {
        fn take<T: GroupTable>(t: &mut T, alloc: ColAlloc) -> T::EmitSrc {
            let empty = t.new_like(alloc);
            std::mem::replace(t, empty).into_emit_src()
        }
        match &mut self.partial_result_map {
            KernelTable::Faithful(t) => EmitSrc::Faithful(take(t, alloc)),
            KernelTable::Flat(t) => EmitSrc::Flat(take(t, alloc)),
            KernelTable::Compare(t) => EmitSrc::Compare(take(t, alloc)),
        }
    }

    /// Appends the final results of at most `budget` groups of `src` to `result`, stopping
    /// early when `result.is_full()`. Returns how many groups were emitted and whether
    /// `result` is full. An `AppendFinalResult2Chunk` error is returned (Ruling R21, see the
    /// caller).
    // glue: N6 step 2 (kernel dispatch of the budgeted emit loop)
    pub(crate) fn emit_step(
        &self,
        src: &mut EmitSrc,
        result: &mut Chunk,
        budget: usize,
        agg_funcs: &[Option<Arc<dyn AggFunc>>],
        eval_ctx: &dyn EvalContext,
    ) -> Result<(usize, bool), Error> {
        match src {
            EmitSrc::Faithful(s) => {
                emit_step_in::<FaithfulGroupTable>(s, result, budget, agg_funcs, eval_ctx)
            }
            EmitSrc::Flat(s) => {
                emit_step_in::<FlatGroupTable>(s, result, budget, agg_funcs, eval_ctx)
            }
            EmitSrc::Compare(s) => {
                emit_step_in::<CompareGroupTable>(s, result, budget, agg_funcs, eval_ctx)
            }
        }
    }

    /// Installs a disk-restored partition table for emission (`D01.10` SP7).
    // glue: D01.10 SP7 HashAggFinalWorker.restoreDataFromDisk sets restored partition map
    pub(crate) fn set_restored_table(&mut self, table: FaithfulGroupTable) {
        self.partial_result_map = KernelTable::Faithful(table);
    }

    /// Drops the result table's groups and frees it.
    // glue: N6 step 1 (Rule 14 split: release of partialResultMap in HashAggFinalWorker.cleanup)
    pub(crate) fn clear_and_shrink(&mut self) {
        match &mut self.partial_result_map {
            KernelTable::Faithful(t) => t.clear_and_shrink(),
            KernelTable::Flat(t) => t.clear_and_shrink(),
            KernelTable::Compare(t) => t.clear_and_shrink(),
        }
    }
}
