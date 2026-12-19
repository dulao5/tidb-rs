//! The compare mode (spec `specs/exceptions/N6-hashagg/spec.md` §4.4): a [`GroupTable`] that
//! runs the L1 table as usual and the flat table beside it on the same keys.
//!
//! The results and the partitioning come from L1; the flat table only groups (no aggregate
//! function is called for it, so no warning is produced twice). Checked:
//! 1. every lookup: both tables make the same "new group" decision, and the flat table's
//!    stored key equals the row's key;
//! 2. after every chunk of a partial worker: the group counts summed over its partitions;
//! 3. after a final worker's merges and at the start of its emission: its group counts; when
//!    the last final worker starts emitting, the counts summed over all final workers.
//!
//! By induction, (1) means both tables split the rows into the same groups. A disagreement is
//! logged at `error` (the check, the key in hex, the row and batch numbers, the statement's
//! hash seed); `compare` keeps L1's result, `compare-strict` fails the statement with an
//! internal error.

use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use tidb_base::Error;
use tidb_chunk::ColAlloc;

use crate::aggfuncs::{AggFunc, PartialResult};

use super::GroupTable;
use super::faithful::{FaithfulGroupTable, FaithfulGroups};
use super::flat::{FlatGroupTable, FlatGroups, FlatHasher};

/// The per-statement state of the compare mode.
pub(crate) struct CompareCtx {
    pub(crate) hasher: FlatHasher,
    pub(crate) seed: u64,
    pub(crate) strict: bool,
    /// Whether the executor has been opened with this kernel before (a reopen, e.g. the inner
    /// side of an apply, logs the new seed at debug level only).
    pub(crate) opened: bool,
    /// Final workers of the statement; the last one to start emitting compares the sums.
    final_workers: AtomicUsize,
    final_started: AtomicUsize,
    final_faithful: AtomicUsize,
    final_flat: AtomicUsize,
    /// Disagreements seen (tests).
    pub(crate) mismatches: AtomicU64,
    /// Test hook: the flat table reports this key's new group as an existing one, so the
    /// kernels disagree on its first lookup.
    #[cfg(test)]
    pub(crate) hide_new_group: Option<Vec<u8>>,
}

impl CompareCtx {
    // glue: N6 step 2 (compare mode state)
    pub(crate) fn new(seed: u64, strict: bool) -> Self {
        CompareCtx {
            hasher: FlatHasher::new(seed),
            seed,
            strict,
            opened: false,
            final_workers: AtomicUsize::new(0),
            final_started: AtomicUsize::new(0),
            final_faithful: AtomicUsize::new(0),
            final_flat: AtomicUsize::new(0),
            mismatches: AtomicU64::new(0),
            #[cfg(test)]
            hide_new_group: None,
        }
    }

    /// Counts one final worker of the statement.
    // glue: N6 step 2 (compare mode)
    pub(crate) fn register_final_worker(&self) {
        self.final_workers.fetch_add(1, Ordering::SeqCst);
    }

    /// Logs a disagreement; an internal error in `compare-strict`.
    // glue: N6 step 2 (compare mode report, spec §4.4)
    fn report(&self, check: &str, key: &[u8], row: usize, batch: u64) -> Result<(), Error> {
        self.mismatches.fetch_add(1, Ordering::SeqCst);
        let mut hex = String::with_capacity(key.len() * 2);
        for b in key {
            let _ = write!(hex, "{b:02x}");
        }
        tidb_base::log_error!(
            "hash aggregation kernels disagree",
            "check" => check,
            "key" => hex.as_str(),
            "row" => row as u64,
            "batch" => batch,
            "seed" => self.seed,
            "strict" => self.strict,
        );
        if self.strict {
            return Err(Error::plain(
                "internal error: the hash aggregation kernels disagree (compare-strict)",
            ));
        }
        Ok(())
    }
}

/// The L1 table and the flat table on the same keys.
pub(crate) struct CompareGroupTable {
    faithful: FaithfulGroupTable,
    flat: FlatGroupTable,
    ctx: Arc<CompareCtx>,
    /// The check the last lookup failed, reported by [`GroupTable::check_lookup`].
    mismatch: Option<&'static str>,
}

/// The groups of a compare table being merged.
pub(crate) struct CompareMergeSrc {
    faithful: FaithfulGroups,
    flat: FlatGroups,
}

/// The groups of a compare table being emitted: L1's, after the count check.
pub(crate) struct CompareEmitSrc {
    faithful: FaithfulGroups,
    pending: Option<Error>,
}

impl GroupTable for CompareGroupTable {
    type Ctx = Arc<CompareCtx>;
    type Gid = ((), u32);
    type KeyBuf = Vec<Vec<u8>>;
    type MergeSrc = CompareMergeSrc;
    type EmitSrc = CompareEmitSrc;
    const ORDERED: bool = false;
    const CHECKS: bool = true;

    // glue: N6 step 2 (compare table)
    fn new_in(alloc: ColAlloc, ctx: &Arc<CompareCtx>) -> Self {
        CompareGroupTable {
            faithful: FaithfulGroupTable::new_in(alloc.clone(), &()),
            flat: FlatGroupTable::new(alloc),
            ctx: Arc::clone(ctx),
            mismatch: None,
        }
    }

    // glue: N6 step 2 (compare table)
    fn new_like(&self, alloc: ColAlloc) -> Self {
        Self::new_in(alloc, &self.ctx)
    }

    // glue: N6 step 2 (compare table: L1 decides)
    fn is_empty(&self) -> bool {
        self.faithful.is_empty()
    }

    // glue: N6 step 2 (compare table: L1 decides)
    fn group_count(&self) -> usize {
        self.faithful.group_count()
    }

    // glue: N6 step 2 (compare table: the flat table's hash; L1 does not use one)
    #[inline]
    fn hash_key(ctx: &Arc<CompareCtx>, key: &[u8]) -> u64 {
        ctx.hasher.hash(key)
    }

    // glue: N6 step 2 (compare table: L1's partition)
    #[inline]
    fn partition(key: &[u8], hash: u64, n: usize) -> usize {
        FaithfulGroupTable::partition(key, hash, n)
    }

    // glue: N6 step 2 (compare table: L1 inserts with the functions, the flat table without)
    fn find_or_insert_new(
        &mut self,
        key: &[u8],
        hash: u64,
        agg_funcs: &[Option<Arc<dyn AggFunc>>],
        cap: usize,
    ) -> Result<(((), u32), bool), Error> {
        let ((), faithful_new) = self
            .faithful
            .find_or_insert_new(key, hash, agg_funcs, cap)?;
        let (g, flat_new) = self.flat.find_or_insert_new(key, hash, &[], 0)?;
        #[cfg(test)]
        let flat_new = flat_new && self.ctx.hide_new_group.as_deref() != Some(key);
        if faithful_new != flat_new {
            self.mismatch = Some("new group");
        } else if self.flat.key(g) != key {
            self.mismatch = Some("stored key");
        }
        Ok((((), g), faithful_new))
    }

    // glue: N6 step 2 (compare table: L1's results)
    fn results_mut(&mut self, gid: ((), u32), key: &[u8]) -> &mut [PartialResult] {
        let ((), _) = gid;
        self.faithful.results_mut((), key)
    }

    // glue: N6 step 2 (compare table: per-lookup check, spec §4.4 items 1-2)
    fn check_lookup(
        &mut self,
        ctx: &Arc<CompareCtx>,
        key: &[u8],
        row: usize,
        batch: u64,
    ) -> Result<(), Error> {
        match self.mismatch.take() {
            None => Ok(()),
            Some(check) => ctx.report(check, key, row, batch),
        }
    }

    // glue: N6 step 2 (compare table: a partial worker's group counts, spec §4.4 item 3)
    fn check_partitions(tables: &[Self], ctx: &Arc<CompareCtx>, batch: u64) -> Result<(), Error> {
        let faithful: usize = tables.iter().map(|t| t.faithful.group_count()).sum();
        let flat: usize = tables.iter().map(|t| t.flat.group_count()).sum();
        if faithful != flat {
            return ctx.report("partial worker group count", b"", 0, batch);
        }
        Ok(())
    }

    // glue: N6 step 2 (compare table)
    fn into_merge_src(self) -> CompareMergeSrc {
        CompareMergeSrc {
            faithful: self.faithful.into_merge_src(),
            flat: self.flat.into_merge_src(),
        }
    }

    // glue: N6 step 2 (compare table: L1 decides)
    fn merge_src_len(src: &CompareMergeSrc) -> usize {
        FaithfulGroupTable::merge_src_len(&src.faithful)
    }

    // glue: N6 step 2 (compare table: both merge the same number of groups; counts checked at the end)
    fn merge_step<F>(
        &mut self,
        src: &mut CompareMergeSrc,
        budget: usize,
        merge: F,
    ) -> Result<usize, Error>
    where
        F: FnMut(&mut [PartialResult], &mut [PartialResult]) -> Result<(), Error>,
    {
        let n = self.faithful.merge_step(&mut src.faithful, budget, merge)?;
        self.flat.merge_step(&mut src.flat, n, |_, _| Ok(()))?;
        if FaithfulGroupTable::merge_src_len(&src.faithful) == 0 {
            let rest = FlatGroupTable::merge_src_len(&src.flat);
            self.flat.merge_step(&mut src.flat, rest, |_, _| Ok(()))?;
            if self.faithful.group_count() != self.flat.group_count() {
                self.ctx.report("merged group count", b"", 0, 0)?;
            }
        }
        Ok(n)
    }

    // glue: N6 step 2 (compare table: the final counts, spec §4.4)
    fn into_emit_src(self) -> CompareEmitSrc {
        let ctx = &self.ctx;
        let (faithful, flat) = (self.faithful.group_count(), self.flat.group_count());
        let mut pending = None;
        if faithful != flat {
            pending = ctx.report("final worker group count", b"", 0, 0).err();
        }
        ctx.final_faithful.fetch_add(faithful, Ordering::SeqCst);
        ctx.final_flat.fetch_add(flat, Ordering::SeqCst);
        let started = ctx.final_started.fetch_add(1, Ordering::SeqCst) + 1;
        if started == ctx.final_workers.load(Ordering::SeqCst)
            && ctx.final_faithful.load(Ordering::SeqCst) != ctx.final_flat.load(Ordering::SeqCst)
            && let Err(err) = ctx.report("statement group count", b"", 0, 0)
        {
            pending.get_or_insert(err);
        }
        CompareEmitSrc {
            faithful: self.faithful.into_emit_src(),
            pending,
        }
    }

    // glue: N6 step 2 (compare table)
    fn emit_src_len(src: &CompareEmitSrc) -> usize {
        FaithfulGroupTable::emit_src_len(&src.faithful) + usize::from(src.pending.is_some())
    }

    // glue: N6 step 2 (compare table: L1's emission after a pending compare-strict error)
    fn emit_step<F>(
        src: &mut CompareEmitSrc,
        budget: usize,
        emit: F,
    ) -> Result<(usize, bool), Error>
    where
        F: FnMut(&mut [PartialResult]) -> Result<bool, Error>,
    {
        if let Some(err) = src.pending.take() {
            return Err(err);
        }
        FaithfulGroupTable::emit_step(&mut src.faithful, budget, emit)
    }

    // glue: D01.10 SP7 compare-table delegates spill iteration to faithful table
    fn for_each_group<F>(&self, f: F) -> Result<(), Error>
    where
        F: FnMut(&[u8], &[PartialResult]) -> Result<(), Error>,
    {
        self.faithful.for_each_group(f)
    }

    // glue: N6 step 2 (compare table)
    fn clear_and_shrink(&mut self) {
        self.faithful.clear_and_shrink();
        self.flat.clear_and_shrink();
    }
}
