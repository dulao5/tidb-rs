//! The L1 [`GroupTable`]: the `AggPartialResultMapper` (`MemAwareMap` of group key bytes →
//! partial results) the hash aggregation used before the N6 split, allocating in A1's
//! `TrackedAlloc` (N6 step 1, spec `specs/exceptions/N6-hashagg/spec.md` §4.2).

use std::sync::Arc;

use allocator_api2::boxed::Box as AllocBox;
use allocator_api2::vec::Vec as AllocVec;
use tidb_base::Error;
use tidb_chunk::ColAlloc;

use crate::aggfuncs::{
    AggFunc, AggPartialResultMapper, PartialResult, new_agg_partial_result_mapper_in,
};

use super::super::agg_hash_executor::{nil_agg_func, tracked_key_box};
use super::GroupTable;

/// The L1 group table: Go's `aggfuncs.AggPartialResultMapper`, with keys, partial-result
/// slices and the table allocated in the table's `ColAlloc` (A1).
pub(crate) struct L1GroupTable {
    m: AggPartialResultMapper<ColAlloc>,
}

impl GroupTable for L1GroupTable {
    type Key = AllocBox<[u8], ColAlloc>;
    type Results = AllocVec<PartialResult, ColAlloc>;

    // glue: N6 step 1 (Rule 14 split: L1 table, NewAggPartialResultMapper in an allocator)
    fn new_in(alloc: ColAlloc) -> Self {
        L1GroupTable {
            m: new_agg_partial_result_mapper_in(alloc, 0),
        }
    }

    // glue: N6 step 1 (Rule 14 split: L1 table)
    fn is_empty(&self) -> bool {
        self.m.m.is_empty()
    }

    // glue: N6 step 1 (Rule 14 split: L1 table)
    fn contains(&self, key: &[u8]) -> bool {
        self.m.m.contains_key(key)
    }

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

    // glue: N6 step 1 (Rule 14 split: L1 table)
    fn get_mut(&mut self, key: &[u8]) -> Option<&mut [PartialResult]> {
        self.m.m.get_mut(key).map(|prs| prs.as_mut_slice())
    }

    // glue: N6 step 1 (Rule 14 split: L1 table, MemAwareMap.Set of a merged group)
    fn insert_group(&mut self, key: Self::Key, results: Self::Results) {
        self.m.set(key, results);
    }

    // glue: N6 step 1 (Rule 14 split: L1 table, consuming iteration of the map)
    fn into_groups(self) -> impl ExactSizeIterator<Item = (Self::Key, Self::Results)> + Send {
        self.m.m.into_iter()
    }

    // glue: N6 step 1 (Rule 14 split: L1 table)
    fn clear_and_shrink(&mut self) {
        self.m.m.clear();
        self.m.m.shrink_to_fit();
    }
}
