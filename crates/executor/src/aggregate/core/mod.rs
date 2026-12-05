//! The synchronous algorithm state of the hash aggregation (N6 step 1, Rule 14 split; spec
//! `specs/exceptions/N6-hashagg/spec.md` §4.2).
//!
//! The workers and the executor (`agg_hash_partial_worker.rs`, `agg_hash_final_worker.rs`,
//! `agg_hash_executor.rs`) are shells: channels, tasks, `finishCh`, error reporting, runtime
//! stats and the `CheckpointStride` awaits. The cores here are synchronous and generic over the
//! [`GroupTable`]:
//! - [`HashAggPartialCore`] runs `HashAggPartialWorker.updatePartialResult`.
//! - [`HashAggFinalCore`] runs the merge and emission of `HashAggFinalWorker` as budgeted
//!   steps; the shell awaits `CheckpointStride` between two steps.
//! - [`HashAggUnparallelCore`] runs the per-row body of `HashAggExec.execute` and the output
//!   part of `HashAggExec.unparallelExec`.
//!
//! The memory checkpoints, the KILL checks and the `TrackedAlloc` flush points are those of the
//! code before the split (spec §4.5).

use std::borrow::Borrow;
use std::ops::DerefMut;
use std::sync::Arc;

use tidb_base::Error;
use tidb_chunk::ColAlloc;
use tidb_memory::TrackedAlloc;
use tidb_memory::tracker::Tracker;

use crate::aggfuncs::{AggFunc, PartialResult};

pub(crate) mod final_;
pub(crate) mod l1;
pub(crate) mod partial;
pub(crate) mod unparallel;

pub(crate) use final_::HashAggFinalCore;
pub(crate) use l1::L1GroupTable;
pub(crate) use partial::HashAggPartialCore;
pub(crate) use unparallel::HashAggUnparallelCore;

/// Distinguishes regular evaluation/aggregation errors from A1 memory-quota checkpoint errors
/// inside `HashAggPartialWorker` so memory-quota errors follow Go's `Consume` panic →
/// `recoveryHashAgg` path (no `setError`, does not set `has_error`) per spec §4.5 (D12.3).
pub(crate) enum CoreErr {
    Regular(Error),
    MemQuota(Error),
}

/// What a core reads from its worker (or executor): the aggregate functions, and the
/// `TrackedAlloc` account and tracker of the A1 memory checkpoints.
pub(crate) struct AggCtx<'a> {
    pub(crate) agg_funcs: &'a [Option<Arc<dyn AggFunc>>],
    pub(crate) alloc: &'a TrackedAlloc,
    pub(crate) mem_tracker: &'a Arc<Tracker>,
}

/// The group table of a hash aggregation: group key bytes → one partial result per aggregate
/// function.
///
/// One implementation now, [`L1GroupTable`] (the L1 `AggPartialResultMapper`); N6's
/// `FlatGroupTable` is the second one in step 2 (spec §4.3). Core-internal, so it may still
/// change then.
pub(crate) trait GroupTable: Send + Sized {
    /// The key of a group moved out of the table by [`GroupTable::into_groups`].
    type Key: Borrow<[u8]> + Send;
    /// The partial results of a group moved out of the table.
    type Results: DerefMut<Target = [PartialResult]> + Send;

    /// An empty table allocating in `alloc`.
    fn new_in(alloc: ColAlloc) -> Self;

    /// Whether the table has no group.
    fn is_empty(&self) -> bool;

    /// Whether group `key` is in the table.
    fn contains(&self, key: &[u8]) -> bool;

    /// Inserts group `key`, which is not in the table, with freshly allocated partial results
    /// (`alloc_partial_result` of each function, in order; room for `cap`). A nil function
    /// fails before the group is inserted.
    fn insert_new_group(
        &mut self,
        key: &[u8],
        agg_funcs: &[Option<Arc<dyn AggFunc>>],
        cap: usize,
    ) -> Result<(), Error>;

    /// The partial results of group `key`.
    fn get_mut(&mut self, key: &[u8]) -> Option<&mut [PartialResult]>;

    /// Inserts a group moved out of another table (the final worker's merge).
    fn insert_group(&mut self, key: Self::Key, results: Self::Results);

    /// Moves the groups out of the table. Each group is freed when the caller drops it; the
    /// groups not yet yielded and the table itself when the iterator is dropped.
    fn into_groups(self) -> impl ExactSizeIterator<Item = (Self::Key, Self::Results)> + Send;

    /// Drops every group and frees the table.
    fn clear_and_shrink(&mut self);
}
