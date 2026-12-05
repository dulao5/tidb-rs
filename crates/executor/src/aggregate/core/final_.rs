//! The synchronous core of `HashAggFinalWorker` (N6 step 1, Rule 14 split; spec
//! `specs/exceptions/N6-hashagg/spec.md` §4.2): the result table, the merge of one input table
//! and the emission of the final results, as budgeted steps generic over the [`GroupTable`].
//!
//! The worker (`agg_hash_final_worker.rs`) drives the steps: it awaits `CheckpointStride`
//! between two steps (N3 cooperative yield and KILL check, M-KILL), sends full result chunks,
//! and keeps the memory checkpoint of `mergeInputIntoResultMap`. A step never awaits, so the
//! core stays synchronous.

use tidb_base::Error;
use tidb_chunk::ColAlloc;
use tidb_chunk::chunk::Chunk;
use tidb_expression::context::EvalContext;

use std::borrow::Borrow;
use std::sync::Arc;

use crate::aggfuncs::{AggFunc, PartialResult};

use super::super::agg_hash_executor::nil_agg_func;
use super::GroupTable;

/// The algorithm state of one final worker: the table its inputs are merged into.
pub(crate) struct HashAggFinalCore<T: GroupTable> {
    pub(crate) partial_result_map: T,
}

impl<T: GroupTable> HashAggFinalCore<T> {
    // glue: N6 step 1 (Rule 14 split: final worker core)
    pub(crate) fn new(partial_result_map: T) -> Self {
        HashAggFinalCore { partial_result_map }
    }

    /// Starts merging `input`: returns its groups to pass to [`Self::merge_step`], or `None`
    /// when a fast path already finished the merge (no group iterated, no flush, no
    /// checkpoint).
    // glue: N6 step 1 (Rule 14 split: fast paths of HashAggFinalWorker.mergeInputIntoResultMap)
    pub(crate) fn begin_merge(
        &mut self,
        input: T,
    ) -> Option<impl ExactSizeIterator<Item = (T::Key, T::Results)> + Send + use<T>> {
        // Fast path: skip iterating, flushing, and checkpointing empty partition maps.
        // (This also originally avoided a hashbrown 0.17.1 allocator leak on zero-capacity
        // `HashMap::into_iter()`, which is fixed at the root by bumping hashbrown to 0.17.2.)
        if input.is_empty() {
            return None;
        }
        // As w.partialResultMap is empty when we get the first input, directly assign it.
        if self.partial_result_map.is_empty() {
            self.partial_result_map = input;
            return None;
        }
        Some(input.into_groups())
    }

    /// Merges at most `budget` groups of `src` into the result table; returns how many.
    // glue: N6 step 1 (Rule 14 split: budgeted merge loop of HashAggFinalWorker.mergeInputIntoResultMap)
    pub(crate) fn merge_step(
        &mut self,
        src: &mut impl Iterator<Item = (T::Key, T::Results)>,
        budget: usize,
        agg_funcs: &[Option<Arc<dyn AggFunc>>],
        eval_ctx: &dyn EvalContext,
    ) -> Result<usize, Error> {
        let mut n = 0;
        while n < budget {
            let Some((key, mut value)) = src.next() else {
                break;
            };
            n += 1;
            if let Some(dst_val) = self.partial_result_map.get_mut(key.borrow()) {
                let value: &mut [PartialResult] = &mut value;
                for (j, af) in agg_funcs.iter().enumerate() {
                    nil_agg_func(af)?.merge_partial_result(
                        eval_ctx,
                        &mut value[j],
                        &mut dst_val[j],
                    )?;
                }
            } else {
                self.partial_result_map.insert_group(key, value);
            }
        }
        Ok(n)
    }

    /// Moves the groups of the result table out for [`Self::emit_step`], leaving an empty
    /// table in `alloc`, so partial results are freed as rows are emitted.
    // glue: N6 step 1 (Rule 14 split: drain of HashAggFinalWorker.generateResultAndSend)
    pub(crate) fn take_groups(
        &mut self,
        alloc: ColAlloc,
    ) -> impl ExactSizeIterator<Item = (T::Key, T::Results)> + Send + use<T> {
        std::mem::replace(&mut self.partial_result_map, T::new_in(alloc)).into_groups()
    }

    /// Appends the final results of at most `budget` groups of `src` to `result`, stopping
    /// early when `result.is_full()`. Returns how many groups were emitted and whether
    /// `result` is full. An `AppendFinalResult2Chunk` error is returned (Ruling R21, see the
    /// caller).
    // glue: N6 step 1 (Rule 14 split: budgeted emit loop of HashAggFinalWorker.generateResultAndSend)
    pub(crate) fn emit_step(
        &self,
        src: &mut impl Iterator<Item = (T::Key, T::Results)>,
        result: &mut Chunk,
        budget: usize,
        agg_funcs: &[Option<Arc<dyn AggFunc>>],
        eval_ctx: &dyn EvalContext,
    ) -> Result<(usize, bool), Error> {
        let mut n = 0;
        while n < budget {
            let Some((_, mut results)) = src.next() else {
                break;
            };
            n += 1;
            let results: &mut [PartialResult] = &mut results;
            for (j, af) in agg_funcs.iter().enumerate() {
                let f = nil_agg_func(af)?;
                f.append_final_result2_chunk(eval_ctx, &mut results[j], result)?;
            }

            if agg_funcs.is_empty() {
                result.set_num_virtual_rows(result.num_rows() + 1);
            }

            if result.is_full() {
                return Ok((n, true));
            }
        }
        Ok((n, false))
    }

    /// Drops the result table's groups and frees it.
    // glue: N6 step 1 (Rule 14 split: release of partialResultMap in HashAggFinalWorker.cleanup)
    pub(crate) fn clear_and_shrink(&mut self) {
        self.partial_result_map.clear_and_shrink();
    }
}
