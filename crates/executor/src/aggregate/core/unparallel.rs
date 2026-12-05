//! go-file: pkg/executor/aggregate/agg_hash_executor.go
//!
//! The synchronous core of the single-threaded `HashAggExec` (N6 step 1, Rule 14 split; spec
//! `specs/exceptions/N6-hashagg/spec.md` §4.2): the group set, the group keys in insertion
//! order and the group table, the per-row body of `execute` and the output part of
//! `unparallelExec`, generic over the [`GroupTable`]. The executor (`agg_hash_executor.rs`)
//! keeps the child chunks, the group-key computation, the spill state and the memory
//! checkpoint at the end of each chunk.

use std::sync::atomic::{AtomicU32, Ordering};

use allocator_api2::boxed::Box as AllocBox;
use allocator_api2::vec::Vec as AllocVec;
use tidb_base::Error;
use tidb_chunk::ColAlloc;
use tidb_chunk::chunk::Chunk;
use tidb_expression::context::EvalContext;
use tidb_expression::expression::EvalState;
use tidb_kv::set::{StringSetWithMemoryUsage, new_string_set_with_memory_usage};

use crate::aggfuncs::PartialResult;

use super::super::agg_hash_executor::{nil_agg_func, tracked_key_box};
use super::{AggCtx, GroupTable};

/// The algorithm state of the single-threaded `HashAggExec` (Go's `groupSet`, `groupKeys`,
/// `partialResultMap` and `cursor4GroupKey`). `None` / empty before `Open` and after `Close`.
pub(crate) struct HashAggUnparallelCore<T: GroupTable> {
    partial_result_map: Option<T>,
    group_set: Option<StringSetWithMemoryUsage<ColAlloc>>,
    group_keys: AllocVec<AllocBox<[u8], ColAlloc>, ColAlloc>,
    cursor4_group_key: usize,
}

impl<T: GroupTable> HashAggUnparallelCore<T> {
    /// The state before `Open`.
    // glue: N6 step 1 (Rule 14 split: unparallel core)
    pub(crate) fn new() -> Self {
        HashAggUnparallelCore {
            partial_result_map: None,
            group_set: None,
            group_keys: AllocVec::new_in(ColAlloc::Global),
            cursor4_group_key: 0,
        }
    }

    /// Fresh empty containers in `alloc` and the output cursor at the start
    /// (`initForUnparallelExec`, `resetSpillMode`).
    // glue: N6 step 1 (Rule 14 split: the container reset of initForUnparallelExec / resetSpillMode)
    pub(crate) fn reset(&mut self, alloc: ColAlloc) {
        let (group_set, _) = new_string_set_with_memory_usage(alloc.clone());
        self.group_set = Some(group_set);
        self.partial_result_map = Some(T::new_in(alloc.clone()));
        self.group_keys = AllocVec::new_in(alloc);
        self.cursor4_group_key = 0;
    }

    /// Drops the `TrackedAlloc`-backed containers (the caller flushes the account).
    // glue: N6 step 1 (Rule 14 split: the container release of HashAggExec's drop_unparallel_tracked_state)
    pub(crate) fn drop_tracked_state(&mut self) {
        self.group_keys = AllocVec::new_in(ColAlloc::Global);
        self.group_set = None;
        self.partial_result_map = None;
    }

    /// Rewinds the output cursor (`resetSpillMode`).
    // glue: N6 step 1 (Rule 14 split: e.cursor4GroupKey = 0 of resetSpillMode)
    pub(crate) fn rewind(&mut self) {
        self.cursor4_group_key = 0;
    }

    /// The number of groups (`groupSet.Count()`).
    // glue: N6 step 1 (Rule 14 split: groupSet.Count in unparallelExec)
    pub(crate) fn group_count(&self) -> isize {
        self.group_set
            .as_ref()
            .expect("Open initialized groupSet")
            .count()
    }

    /// Adds the empty group of an aggregation without GROUP BY and without input (its partial
    /// results are allocated when it is output).
    // glue: N6 step 1 (Rule 14 split: the empty group of unparallelExec)
    pub(crate) fn add_empty_group(&mut self, alloc: ColAlloc) {
        self.group_set
            .as_mut()
            .expect("Open initialized groupSet")
            .insert(b"");
        self.group_keys.push(tracked_key_box(b"", alloc));
    }

    /// Appends the final results of the groups after the cursor, in insertion order, to `chk`.
    /// Returns `true` when it stopped because `chk` is full (the cursor is past the last group
    /// appended), `false` when every group was output.
    // glue: N6 step 1 (Rule 14 split: output loop of HashAggExec.unparallelExec)
    pub(crate) fn emit(
        &mut self,
        chk: &mut Chunk,
        agg: &AggCtx<'_>,
        eval_ctx: &dyn EvalContext,
    ) -> Result<bool, Error> {
        // Since we return e.MaxChunkSize() rows every time, we should not traverse
        // `groupSet` because of its randomness.
        while self.cursor4_group_key < self.group_keys.len() {
            let map = self
                .partial_result_map
                .as_mut()
                .expect("Open initialized partialResultMap");
            let partial_results = Self::get_partial_results_in(
                map,
                agg,
                self.group_keys[self.cursor4_group_key].as_ref(),
            )?;
            if agg.agg_funcs.is_empty() {
                chk.set_num_virtual_rows(chk.num_rows() + 1);
            }
            for (i, af) in agg.agg_funcs.iter().enumerate() {
                nil_agg_func(af)?.append_final_result2_chunk(
                    eval_ctx,
                    &mut partial_results[i],
                    chk,
                )?;
            }
            if chk.is_full() {
                self.cursor4_group_key += 1;
                return Ok(true);
            }
            self.cursor4_group_key += 1;
        }
        Ok(false)
    }

    /// Updates the partial results of every row of `chk` (group keys in `group_key_buffer`).
    /// In spill mode (`in_spill_mode == 1`, read per row) a row of a new group is not
    /// aggregated but appended to `sel` once the group set is not empty.
    // glue: N6 step 1 (Rule 14 split: per-row loop of HashAggExec.execute)
    #[allow(clippy::too_many_arguments)]
    #[allow(clippy::needless_range_loop)] // The loop of HashAggExec.execute, moved as is.
    pub(crate) fn update_chunk(
        &mut self,
        chk: &Chunk,
        group_key_buffer: &[Vec<u8>],
        in_spill_mode: &AtomicU32,
        agg: &AggCtx<'_>,
        eval_ctx: &dyn EvalContext,
        eval_state: &EvalState,
        sel: &mut Vec<usize>,
    ) -> Result<(), Error> {
        let num_rows = chk.num_rows();
        let group_set = self.group_set.as_mut().expect("Open initialized groupSet");
        let partial_result_map = self
            .partial_result_map
            .as_mut()
            .expect("Open initialized partialResultMap");
        for j in 0..num_rows {
            let group_key = group_key_buffer[j].as_slice();
            if !group_set.exist(group_key) {
                if in_spill_mode.load(Ordering::SeqCst) == 1 && group_set.count() > 0 {
                    sel.push(j);
                    continue;
                }
                group_set.insert(group_key);
                self.group_keys.push(tracked_key_box(
                    group_key,
                    ColAlloc::Tracked(agg.alloc.clone()),
                ));
            }
            let partial_results = Self::get_partial_results_in(partial_result_map, agg, group_key)?;
            let tmp_buf = [chk.get_row(j)];
            for (i, af) in agg.agg_funcs.iter().enumerate() {
                nil_agg_func(af)?.update_partial_result(
                    eval_ctx,
                    eval_state,
                    &tmp_buf,
                    &mut partial_results[i],
                )?;
            }
        }
        Ok(())
    }

    /// Looks up (or allocates) the partial results slice for `group_key`.
    ///
    /// Takes the table instead of `self` so callers can borrow `group_key` zero-copy from the
    /// executor's `group_key_buffer` or from `group_keys` (D12.3 spec §4.1). Runs the memory
    /// checkpoint only when a new group is created (matching Go's positive `Consume` in
    /// `getPartialResults`, A1 §3.3).
    // go: HashAggExec.getPartialResults L2 (split borrows for zero-copy key; A1 checkpoint only on new group; returns Result for nil AggFunc/quota)
    fn get_partial_results_in<'a>(
        partial_result_map: &'a mut T,
        agg: &AggCtx<'_>,
        group_key: &[u8],
    ) -> Result<&'a mut [PartialResult], Error> {
        if !partial_result_map.contains(group_key) {
            partial_result_map.insert_new_group(group_key, agg.agg_funcs, agg.agg_funcs.len())?;
            agg.alloc.flush();
            agg.mem_tracker.checkpoint()?;
        }
        Ok(partial_result_map
            .get_mut(group_key)
            .expect("key present after lookup or insert"))
    }
}
