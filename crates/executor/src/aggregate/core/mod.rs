//! The synchronous algorithm state of the hash aggregation (N6, the HashAgg kernel exception;
//! spec `specs/exceptions/N6-hashagg/spec.md` §4.2–§4.4).
//!
//! The workers and the executor (`agg_hash_partial_worker.rs`, `agg_hash_final_worker.rs`,
//! `agg_hash_executor.rs`) are shells: channels, tasks, `finishCh`, error reporting, runtime
//! stats and the `CheckpointStride` awaits. The cores here are synchronous and generic over the
//! [`GroupTable`]:
//! - [`partial`] runs `HashAggPartialWorker.updatePartialResult`.
//! - [`final_`] runs the merge and emission of `HashAggFinalWorker` as budgeted steps; the
//!   shell awaits `CheckpointStride` between two steps.
//! - [`unparallel`] runs the per-row body of `HashAggExec.execute` and the output part of
//!   `HashAggExec.unparallelExec`.
//!
//! Three group tables implement the trait: [`faithful::FaithfulGroupTable`] (the faithful port, Go's
//! `AggPartialResultMapper`), [`flat::FlatGroupTable`] (the flat table of the exception, §4.3) and
//! [`compare::CompareGroupTable`] (both on the same keys, §4.4). The kernel is chosen once per
//! statement ([`kernel`]); the shells hold the non-generic wrappers ([`HashAggPartialCore`],
//! [`HashAggFinalCore`], [`HashAggUnparallelCore`]) that dispatch once per chunk or per step,
//! never per row.
//!
//! The memory checkpoints, the KILL checks and the `TrackedAlloc` flush points are those of the
//! code before the split, for every kernel (spec §4.5).

use std::sync::Arc;

use tidb_base::Error;
use tidb_base::gostd::time::Location;
use tidb_chunk::ColAlloc;
use tidb_chunk::chunk::Chunk;
use tidb_expression::ExprRef;
use tidb_expression::context::EvalContext;
use tidb_expression::eval::RpnState;
use tidb_expression::expression::EvalState;
use tidb_memory::TrackedAlloc;
use tidb_memory::tracker::Tracker;
use tidb_sessionctx::errctx::Context as ErrCtx;

use crate::aggfuncs::{AggFunc, PartialResult};

pub(crate) mod compare;
pub(crate) mod faithful;
pub(crate) mod final_;
pub(crate) mod flat;
pub(crate) mod kernel;
pub(crate) mod key_batch;
pub(crate) mod partial;
pub(crate) mod unparallel;

#[cfg(test)]
pub(crate) mod test_util;
#[cfg(test)]
mod tests;

pub(crate) use final_::HashAggFinalCore;
pub use kernel::{HASHAGG_KERNEL_ENV, HashAggKernel, hashagg_kernel};
pub(crate) use kernel::{KernelCtx, KernelTable, Partitions};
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

/// The group keys of one input chunk (Go's `groupKey [][]byte` of `GetGroupKey`).
pub(crate) trait KeyBuffer: Default + Send {
    /// Evaluates the group-by items on `input` and encodes one key per row (`GetGroupKey`).
    #[allow(clippy::too_many_arguments)]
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
    ) -> Result<(), Error>;
    /// The number of keys (rows).
    fn num_keys(&self) -> usize;
    /// The key of row `i`.
    fn key(&self, i: usize) -> &[u8];
    /// Go's `getGroupKeyMemUsage` estimate of the buffer.
    fn go_mem_usage(&self) -> i64;
}

/// The group table of a hash aggregation: group key bytes → one partial result per aggregate
/// function (spec §4.2).
///
/// A row is grouped with one hash ([`GroupTable::hash_key`]) and one lookup
/// ([`GroupTable::find_or_insert_new`]) that returns the row's group id; the core then reads
/// the group's partial results with that id ([`GroupTable::results_mut`]). L1's group id is
/// `()` and it keeps looking up by key, so it makes the same map calls as before the split.
pub(crate) trait GroupTable: Send + Sized + 'static {
    /// Per-statement state shared by all tables of the statement (the hash seed; the
    /// compare mode's counters).
    type Ctx: Clone + Send + Sync + 'static;
    /// A group of the table, valid until the table is moved or cleared.
    type Gid: Copy + Send + 'static;
    /// The per-chunk key buffer of this kernel.
    type KeyBuf: KeyBuffer;
    /// The groups of a source table being merged ([`GroupTable::merge_step`]).
    type MergeSrc: Send;
    /// The groups of a table being emitted ([`GroupTable::emit_step`]).
    type EmitSrc: Send;
    /// Whether the table itself keeps the first-appearance order of its groups. The
    /// single-threaded path then needs no separate group set and key list (`groupSet`,
    /// `groupKeys`) and emits the table in group order.
    const ORDERED: bool;
    /// Whether the table checks its lookups ([`GroupTable::check_lookup`],
    /// [`GroupTable::check_partitions`]): the compare mode only. The cores skip the calls
    /// otherwise, so that the hot loops of the other kernels compile as if they were not there.
    const CHECKS: bool = false;

    /// An empty table allocating in `alloc`.
    fn new_in(alloc: ColAlloc, ctx: &Self::Ctx) -> Self;

    /// An empty table of the same statement as `self`, allocating in `alloc`.
    fn new_like(&self, alloc: ColAlloc) -> Self;

    /// Whether the table has no group.
    fn is_empty(&self) -> bool;

    /// The number of groups.
    fn group_count(&self) -> usize;

    /// The hash of a row's key, computed once per row (L1 does not use it: 0).
    fn hash_key(ctx: &Self::Ctx, key: &[u8]) -> u64;

    /// The final worker (of `n`) of a row's key.
    fn partition(key: &[u8], hash: u64, n: usize) -> usize;

    /// The group of `key`, if it is in the table: the single-threaded spill mode looks a
    /// row's group up without inserting it. Only an [`GroupTable::ORDERED`] table is looked up
    /// this way (the others are used with Go's `groupSet`), so only those implement it.
    fn find(&mut self, _key: &[u8], _hash: u64) -> Option<Self::Gid> {
        unreachable!("only an ORDERED group table is looked up without inserting")
    }

    /// The group of `key`; when it is not in the table, inserts it with freshly allocated
    /// partial results (`alloc_partial_result` of each function, in order; room for `cap`)
    /// and returns `true`. A nil function fails before the group is inserted.
    fn find_or_insert_new(
        &mut self,
        key: &[u8],
        hash: u64,
        agg_funcs: &[Option<Arc<dyn AggFunc>>],
        cap: usize,
    ) -> Result<(Self::Gid, bool), Error>;

    /// The partial results of group `gid` (whose key is `key`).
    fn results_mut(&mut self, gid: Self::Gid, key: &[u8]) -> &mut [PartialResult];

    /// The compare mode's check of the last lookup (row `row` of batch `batch`); a no-op for
    /// the other kernels.
    #[inline(always)]
    fn check_lookup(
        &mut self,
        _ctx: &Self::Ctx,
        _key: &[u8],
        _row: usize,
        _batch: u64,
    ) -> Result<(), Error> {
        Ok(())
    }

    /// The compare mode's check of a partial worker's tables after batch `batch`; a no-op for
    /// the other kernels.
    #[inline(always)]
    fn check_partitions(_tables: &[Self], _ctx: &Self::Ctx, _batch: u64) -> Result<(), Error> {
        Ok(())
    }

    /// Moves the table into a merge source.
    fn into_merge_src(self) -> Self::MergeSrc;

    /// The groups of `src` not merged yet.
    fn merge_src_len(src: &Self::MergeSrc) -> usize;

    /// Merges at most `budget` groups of `src` into the table; returns how many. A group the
    /// table has gets `merge(src_results, dst_results)`; a new group is moved in.
    fn merge_step<F>(
        &mut self,
        src: &mut Self::MergeSrc,
        budget: usize,
        merge: F,
    ) -> Result<usize, Error>
    where
        F: FnMut(&mut [PartialResult], &mut [PartialResult]) -> Result<(), Error>;

    /// Moves the table into an emission source.
    fn into_emit_src(self) -> Self::EmitSrc;

    /// The groups of `src` not emitted yet.
    fn emit_src_len(src: &Self::EmitSrc) -> usize;

    /// Calls `emit` on the partial results of at most `budget` groups of `src`, freeing each
    /// group after it; stops early when `emit` returns `true` (the chunk is full). Returns
    /// how many groups were emitted and whether it stopped early.
    fn emit_step<F>(
        src: &mut Self::EmitSrc,
        budget: usize,
        emit: F,
    ) -> Result<(usize, bool), Error>
    where
        F: FnMut(&mut [PartialResult]) -> Result<bool, Error>;

    /// Visits every `(key, partial_results)` group in the table without removing it
    /// (used by parallel HashAgg spill serialization, `D01.10` SP7).
    fn for_each_group<F>(&self, f: F) -> Result<(), Error>
    where
        F: FnMut(&[u8], &[PartialResult]) -> Result<(), Error>;

    /// Drops every group and frees the table.
    fn clear_and_shrink(&mut self);
}
