//! The kernel switch (spec `specs/exceptions/N6-hashagg/spec.md` §4.4): which group table a
//! hash aggregation uses, chosen once per statement.
//!
//! The process-wide value is set at start-up from `--hashagg-kernel` /
//! `TIDB_RS_HASHAGG_KERNEL` (`crates/poc/server/src/main.rs`); `HashAggExec` reads it when it
//! is built and draws the statement's hash seed when it is opened ([`KernelCtx`]). There is no
//! system variable (spec §9.2 item 1).

use std::cell::Cell;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use tidb_chunk::ColAlloc;

use super::GroupTable;
use super::compare::{CompareCtx, CompareGroupTable};
use super::flat::{FlatGroupTable, FlatHasher};
use super::l1::L1GroupTable;

/// The hash aggregation kernel (`--hashagg-kernel`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HashAggKernel {
    /// The faithful port (`l1`, the default).
    #[default]
    L1,
    /// The flat group table (`n6`).
    Flat,
    /// Both on the same keys, L1's result, disagreements logged (`compare`).
    Compare,
    /// As `Compare`, a disagreement fails the statement (`compare-strict`).
    CompareStrict,
}

impl FromStr for HashAggKernel {
    type Err = String;

    // glue: N6 step 2 (--hashagg-kernel values, spec §4.4)
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "l1" => Ok(HashAggKernel::L1),
            "n6" => Ok(HashAggKernel::Flat),
            "compare" => Ok(HashAggKernel::Compare),
            "compare-strict" => Ok(HashAggKernel::CompareStrict),
            other => Err(format!(
                "unknown hash aggregation kernel {other:?} (want l1, n6, compare or compare-strict)"
            )),
        }
    }
}

static KERNEL: AtomicU8 = AtomicU8::new(0);

thread_local! {
    /// Test hooks: the kernel and the hash seed of the hash aggregations built on this thread.
    static TEST_KERNEL: Cell<Option<HashAggKernel>> = const { Cell::new(None) };
    static TEST_SEED: Cell<Option<u64>> = const { Cell::new(None) };
}

/// Sets the process-wide kernel (start-up).
// glue: N6 step 2 (kernel switch, spec §4.4)
pub fn set_hashagg_kernel(k: HashAggKernel) {
    KERNEL.store(k as u8, Ordering::SeqCst);
}

/// The kernel a hash aggregation built now uses.
// glue: N6 step 2 (kernel switch, spec §4.4)
pub fn hashagg_kernel() -> HashAggKernel {
    if let Some(k) = TEST_KERNEL.with(Cell::get) {
        return k;
    }
    match KERNEL.load(Ordering::SeqCst) {
        1 => HashAggKernel::Flat,
        2 => HashAggKernel::Compare,
        3 => HashAggKernel::CompareStrict,
        _ => HashAggKernel::L1,
    }
}

/// Test hook: the kernel of the hash aggregations built on this thread (`None`: the
/// process-wide one).
// glue: N6 step 2 (test hook)
#[cfg(test)]
pub(crate) fn set_test_kernel(k: Option<HashAggKernel>) {
    TEST_KERNEL.with(|c| c.set(k));
}

/// Test hook: the hash seed of the hash aggregations opened on this thread (`None`: random).
// glue: N6 step 2 (test hook, spec §4.3 step 2: a failure is reproducible with its seed)
#[cfg(test)]
pub(crate) fn set_test_seed(seed: Option<u64>) {
    TEST_SEED.with(|c| c.set(seed));
}

/// The kernel of one statement: the kind, and for the flat table its hash seed (drawn when
/// `HashAggExec` is opened, shared by all its workers).
#[derive(Clone)]
pub(crate) enum KernelCtx {
    L1,
    Flat(FlatHasher),
    Compare(Arc<CompareCtx>),
}

impl KernelCtx {
    /// The kernel of a hash aggregation built now (the seed is drawn by [`Self::renew`]).
    // glue: N6 step 2 (kernel read when HashAggExec is built)
    pub(crate) fn current() -> Self {
        Self::with_seed(hashagg_kernel(), 0)
    }

    // glue: N6 step 2 (per-statement kernel state)
    fn with_seed(kind: HashAggKernel, seed: u64) -> Self {
        match kind {
            HashAggKernel::L1 => KernelCtx::L1,
            HashAggKernel::Flat => KernelCtx::Flat(FlatHasher::new(seed)),
            HashAggKernel::Compare => KernelCtx::Compare(Arc::new(CompareCtx::new(seed, false))),
            HashAggKernel::CompareStrict => {
                KernelCtx::Compare(Arc::new(CompareCtx::new(seed, true)))
            }
        }
    }

    /// The kind of the kernel.
    // glue: N6 step 2 (kernel switch)
    pub(crate) fn kind(&self) -> HashAggKernel {
        match self {
            KernelCtx::L1 => HashAggKernel::L1,
            KernelCtx::Flat(_) => HashAggKernel::Flat,
            KernelCtx::Compare(c) if c.strict => HashAggKernel::CompareStrict,
            KernelCtx::Compare(_) => HashAggKernel::Compare,
        }
    }

    /// Fresh per-statement state with a new random hash seed (`HashAggExec.Open`).
    // glue: N6 step 2 (the statement's hash seed, spec §4.3 step 2)
    pub(crate) fn renew(&mut self) {
        let kind = self.kind();
        if kind == HashAggKernel::L1 {
            return;
        }
        let seed = TEST_SEED
            .with(Cell::get)
            .unwrap_or_else(rand::random::<u64>);
        let reopen = matches!(self, KernelCtx::Compare(c) if c.opened);
        *self = Self::with_seed(kind, seed);
        if let KernelCtx::Compare(c) = self {
            if let Some(c) = Arc::get_mut(c) {
                c.opened = true;
            }
            if reopen {
                tidb_base::log_debug!(
                    "hash aggregation reopened in compare mode",
                    "seed" => c.seed,
                    "strict" => c.strict,
                );
            } else {
                tidb_base::log_info!(
                    "hash aggregation runs in compare mode",
                    "seed" => c.seed,
                    "strict" => c.strict,
                );
            }
        }
    }

    /// The compare mode's state (tests).
    // glue: N6 step 2 (for tests)
    #[cfg(test)]
    pub(crate) fn compare_ctx(&self) -> Option<&Arc<CompareCtx>> {
        match self {
            KernelCtx::Compare(c) => Some(c),
            _ => None,
        }
    }
}

/// A group table of one of the kernels: what a partial worker sends to a final worker.
pub(crate) enum KernelTable {
    L1(L1GroupTable),
    Flat(FlatGroupTable),
    Compare(CompareGroupTable),
}

impl KernelTable {
    /// An empty table of the statement's kernel allocating in `alloc`.
    // glue: N6 step 2 (kernel dispatch)
    pub(crate) fn new_in(alloc: ColAlloc, kernel: &KernelCtx) -> Self {
        match kernel {
            KernelCtx::L1 => KernelTable::L1(L1GroupTable::new_in(alloc, &())),
            KernelCtx::Flat(h) => KernelTable::Flat(FlatGroupTable::new_in(alloc, h)),
            KernelCtx::Compare(c) => KernelTable::Compare(CompareGroupTable::new_in(alloc, c)),
        }
    }
}

/// One partial worker's tables, one per final worker, with the per-row group ids of the
/// current chunk.
pub(crate) struct KernelParts<T: GroupTable> {
    pub(crate) tables: Vec<T>,
    pub(crate) ctx: T::Ctx,
    pub(crate) gids: Vec<T::Gid>,
    pub(crate) batch: u64,
}

impl<T: GroupTable> KernelParts<T> {
    // glue: N6 step 2 (a partial worker's tables)
    fn new(n: usize, alloc: &ColAlloc, ctx: &T::Ctx) -> Self {
        KernelParts {
            tables: (0..n).map(|_| T::new_in(alloc.clone(), ctx)).collect(),
            ctx: ctx.clone(),
            gids: Vec::new(),
            batch: 0,
        }
    }
}

/// A partial worker's tables of the statement's kernel (`partialResultsMap`).
pub(crate) enum Partitions {
    L1(KernelParts<L1GroupTable>),
    /// The flat tables and their key buffer.
    Flat(KernelParts<FlatGroupTable>, super::key_batch::KeyBatch),
    Compare(KernelParts<CompareGroupTable>),
}

impl Partitions {
    /// `n` empty tables of the statement's kernel allocating in `alloc`.
    // glue: N6 step 2 (kernel dispatch)
    pub(crate) fn new_in(kernel: &KernelCtx, n: usize, alloc: ColAlloc) -> Self {
        match kernel {
            KernelCtx::L1 => Partitions::L1(KernelParts::new(n, &alloc, &())),
            KernelCtx::Flat(h) => {
                Partitions::Flat(KernelParts::new(n, &alloc, h), Default::default())
            }
            KernelCtx::Compare(c) => Partitions::Compare(KernelParts::new(n, &alloc, c)),
        }
    }

    /// The number of tables (the final concurrency).
    // glue: N6 step 2 (kernel dispatch)
    pub(crate) fn len(&self) -> usize {
        match self {
            Partitions::L1(p) => p.tables.len(),
            Partitions::Flat(p, _) => p.tables.len(),
            Partitions::Compare(p) => p.tables.len(),
        }
    }

    /// Drops the tables.
    // glue: N6 step 2 (kernel dispatch)
    pub(crate) fn clear(&mut self) {
        match self {
            Partitions::L1(p) => p.tables.clear(),
            Partitions::Flat(p, _) => p.tables.clear(),
            Partitions::Compare(p) => p.tables.clear(),
        }
    }

    /// Moves the tables out.
    // glue: N6 step 2 (kernel dispatch)
    pub(crate) fn take(&mut self) -> Vec<KernelTable> {
        match self {
            Partitions::L1(p) => p.tables.drain(..).map(KernelTable::L1).collect(),
            Partitions::Flat(p, _) => p.tables.drain(..).map(KernelTable::Flat).collect(),
            Partitions::Compare(p) => p.tables.drain(..).map(KernelTable::Compare).collect(),
        }
    }
}
