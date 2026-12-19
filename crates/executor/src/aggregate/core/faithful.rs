//! The L1 [`GroupTable`]: the `AggPartialResultMapper` (`MemAwareMap` of group key bytes →
//! partial results) the hash aggregation used before the N6 split, allocating in A1's
//! `TrackedAlloc` (spec `specs/exceptions/N6-hashagg/spec.md` §4.2).
//!
//! It makes the map calls of the code before the split: a row is `contains_key`, then
//! `insert` when new, then `get_mut`; the final worker partitions with `murmur3`, merges by
//! iterating the source map and emits by draining the map.

use std::sync::Arc;

use allocator_api2::boxed::Box as AllocBox;
use allocator_api2::vec::Vec as AllocVec;
use tidb_base::Error;
use tidb_chunk::ColAlloc;
use tidb_chunk::chunk::Chunk;
use tidb_expression::ExprRef;
use tidb_expression::context::EvalContext;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_sessionctx::errctx::Context as ErrCtx;

use tidb_base::gostd::time::Location;

use crate::aggfuncs::{
    AggFunc, AggPartialResultMapper, PartialResult, new_agg_partial_result_mapper_in,
};

use super::super::agg_hash_executor::{nil_agg_func, tracked_key_box};
use super::super::agg_util::{get_group_key, get_group_key_mem_usage, murmur3_sum32};
use super::{GroupTable, KeyBuffer};

/// The groups of an L1 table moved out by its consuming iterator.
pub(crate) type FaithfulGroups = <hashbrown::HashMap<
    AllocBox<[u8], ColAlloc>,
    AllocVec<PartialResult, ColAlloc>,
    hashbrown::DefaultHashBuilder,
    ColAlloc,
> as IntoIterator>::IntoIter;

/// The L1 group table: Go's `aggfuncs.AggPartialResultMapper`, with keys, partial-result
/// slices and the table allocated in the table's `ColAlloc` (A1).
pub(crate) struct FaithfulGroupTable {
    m: AggPartialResultMapper<ColAlloc>,
}

impl FaithfulGroupTable {
    /// Inserts group `key`, which is not in the table, with freshly allocated partial results.
    // glue: N6 step 1 (Rule 14 split: L1 table, the new-group allocation of getPartialResults / getPartialResultsOfEachRow)
    fn insert_new_group(
        &mut self,
        key: &[u8],
        agg_funcs: &[Option<Arc<dyn AggFunc>>],
        cap: usize,
    ) -> Result<(), Error> {
        let alloc = self.m.m.allocator().clone();
        let mut partial_results: AllocVec<PartialResult, ColAlloc> =
            AllocVec::with_capacity_in(cap, alloc.clone());
        for af in agg_funcs {
            partial_results.push(nil_agg_func(af)?.alloc_partial_result());
        }
        let key_box = tracked_key_box(key, alloc);
        self.m.set(key_box, partial_results);
        Ok(())
    }

    /// Whether group `key` is in the table.
    // glue: N6 step 1 (Rule 14 split: L1 table)
    #[inline(always)]
    pub(crate) fn contains(&self, key: &[u8]) -> bool {
        self.m.m.contains_key(key)
    }

    /// Inserts a deserialized group or merges it into an existing group during parallel HashAgg
    /// disk restore (`D01.10` SP7).
    // glue: D01.10 SP7 parallelHashAggSpillHelper.processRow restore insert/merge
    pub(crate) fn insert_or_merge_restored<F>(
        &mut self,
        key: &[u8],
        mut results: AllocVec<PartialResult, ColAlloc>,
        mut merge: F,
    ) -> Result<(), Error>
    where
        F: FnMut(&mut [PartialResult], &mut [PartialResult]) -> Result<(), Error>,
    {
        if let Some(dst_val) = self.m.m.get_mut(key) {
            merge(&mut results, dst_val)?;
        } else {
            let alloc = self.m.m.allocator().clone();
            let key_box = tracked_key_box(key, alloc);
            self.m.set(key_box, results);
        }
        Ok(())
    }
}

impl GroupTable for FaithfulGroupTable {
    type Ctx = ();
    type Gid = ();
    type KeyBuf = Vec<Vec<u8>>;
    type MergeSrc = FaithfulGroups;
    type EmitSrc = FaithfulGroups;
    const ORDERED: bool = false;

    // glue: N6 step 1 (Rule 14 split: L1 table, NewAggPartialResultMapper in an allocator)
    fn new_in(alloc: ColAlloc, _ctx: &()) -> Self {
        FaithfulGroupTable {
            m: new_agg_partial_result_mapper_in(alloc, 0),
        }
    }

    // glue: N6 step 2 (an empty L1 table in an allocator)
    fn new_like(&self, alloc: ColAlloc) -> Self {
        Self::new_in(alloc, &())
    }

    // glue: N6 step 1 (Rule 14 split: L1 table)
    fn is_empty(&self) -> bool {
        self.m.m.is_empty()
    }

    // glue: N6 step 2 (L1 table: the number of groups)
    fn group_count(&self) -> usize {
        self.m.m.len()
    }

    // glue: N6 step 2 (L1 looks up by key and partitions with murmur3: no per-row hash)
    #[inline(always)]
    fn hash_key(_ctx: &(), _key: &[u8]) -> u64 {
        0
    }

    // glue: N6 step 2 (the murmur3 partition of getPartialResultsOfEachRow, moved as is)
    #[inline(always)]
    fn partition(key: &[u8], _hash: u64, n: usize) -> usize {
        (murmur3_sum32(key) as isize % n as isize) as usize
    }

    // glue: N6 step 2 (L1 table: contains_key, then insert when new, as before the split)
    #[inline(always)]
    fn find_or_insert_new(
        &mut self,
        key: &[u8],
        _hash: u64,
        agg_funcs: &[Option<Arc<dyn AggFunc>>],
        cap: usize,
    ) -> Result<((), bool), Error> {
        if self.contains(key) {
            return Ok(((), false));
        }
        self.insert_new_group(key, agg_funcs, cap)?;
        Ok(((), true))
    }

    // glue: N6 step 1 (Rule 14 split: L1 table, get_mut)
    #[inline(always)]
    fn results_mut(&mut self, _gid: (), key: &[u8]) -> &mut [PartialResult] {
        self.m
            .m
            .get_mut(key)
            .map(|prs| prs.as_mut_slice())
            .expect("key present after lookup or insert")
    }

    // glue: N6 step 1 (Rule 14 split: L1 table, consuming iteration of the map)
    fn into_merge_src(self) -> FaithfulGroups {
        self.m.m.into_iter()
    }

    // glue: N6 step 2 (L1 table: groups left in the consuming iterator)
    fn merge_src_len(src: &FaithfulGroups) -> usize {
        src.len()
    }

    // glue: N6 step 1 (Rule 14 split: budgeted merge loop of HashAggFinalWorker.mergeInputIntoResultMap)
    fn merge_step<F>(
        &mut self,
        src: &mut FaithfulGroups,
        budget: usize,
        mut merge: F,
    ) -> Result<usize, Error>
    where
        F: FnMut(&mut [PartialResult], &mut [PartialResult]) -> Result<(), Error>,
    {
        let mut n = 0;
        while n < budget {
            let Some((key, mut value)) = src.next() else {
                break;
            };
            n += 1;
            if let Some(dst_val) = self.m.m.get_mut(&*key) {
                merge(&mut value, dst_val)?;
            } else {
                // MemAwareMap.Set of a merged group.
                self.m.set(key, value);
            }
        }
        Ok(n)
    }

    // glue: N6 step 1 (Rule 14 split: drain of HashAggFinalWorker.generateResultAndSend)
    fn into_emit_src(self) -> FaithfulGroups {
        self.m.m.into_iter()
    }

    // glue: N6 step 2 (L1 table: groups left in the consuming iterator)
    fn emit_src_len(src: &FaithfulGroups) -> usize {
        src.len()
    }

    // glue: N6 step 1 (Rule 14 split: budgeted emit loop of HashAggFinalWorker.generateResultAndSend)
    fn emit_step<F>(
        src: &mut FaithfulGroups,
        budget: usize,
        mut emit: F,
    ) -> Result<(usize, bool), Error>
    where
        F: FnMut(&mut [PartialResult]) -> Result<bool, Error>,
    {
        let mut n = 0;
        while n < budget {
            let Some((_, mut results)) = src.next() else {
                break;
            };
            n += 1;
            if emit(&mut results)? {
                return Ok((n, true));
            }
        }
        Ok((n, false))
    }

    // glue: D01.10 SP7 iterate groups for parallel HashAgg spill
    fn for_each_group<F>(&self, mut f: F) -> Result<(), Error>
    where
        F: FnMut(&[u8], &[PartialResult]) -> Result<(), Error>,
    {
        for (key, results) in &self.m.m {
            f(key.as_ref(), results.as_slice())?;
        }
        Ok(())
    }

    // glue: N6 step 1 (Rule 14 split: L1 table)
    fn clear_and_shrink(&mut self) {
        self.m.m.clear();
        self.m.m.shrink_to_fit();
    }
}

impl KeyBuffer for Vec<Vec<u8>> {
    // glue: N6 step 2 (the L1 key buffer: GetGroupKey into one Vec per row, as before the split)
    fn encode(
        &mut self,
        eval_ctx: &dyn EvalContext,
        err_ctx: &ErrCtx,
        loc: &Arc<Location>,
        vec_enabled: bool,
        st: &EvalState,
        rpn: &mut RpnState,
        input: &Chunk,
        group_by_items: &[ExprRef],
    ) -> Result<(), Error> {
        let buf = std::mem::take(self);
        *self = get_group_key(
            eval_ctx,
            err_ctx,
            loc,
            vec_enabled,
            st,
            rpn,
            input,
            buf,
            group_by_items,
        )?;
        Ok(())
    }

    // glue: N6 step 2 (L1 key buffer)
    #[inline(always)]
    fn num_keys(&self) -> usize {
        self.len()
    }

    // glue: N6 step 2 (L1 key buffer)
    #[inline(always)]
    fn key(&self, i: usize) -> &[u8] {
        self[i].as_slice()
    }

    // glue: N6 step 2 (L1 key buffer: getGroupKeyMemUsage)
    fn go_mem_usage(&self) -> i64 {
        get_group_key_mem_usage(self)
    }
}
