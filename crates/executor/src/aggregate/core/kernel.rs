//! The kernel switch (spec `specs/exceptions/N6-hashagg/spec.md` §4.4): which group table a
//! hash aggregation uses, chosen once per statement.
//!
//! The process-wide value comes from the environment variable `TIDB_RS_HASHAGG_KERNEL`, read
//! once per process; unset or empty means `flat` (N6 step 3, report
//! `specs/exceptions/N6-hashagg/report.md`), an unknown value fails every hash
//! aggregation's `Open` (no silent fallback). `HashAggExec` reads the kernel and draws the
//! statement's hash seed when it is opened ([`KernelCtx::open`]). There is no system variable
//! (spec §9.2 item 1).

use std::cell::Cell;
use std::str::FromStr;
use std::sync::{Arc, OnceLock};

use tidb_chunk::ColAlloc;

use super::GroupTable;
use super::compare::{CompareCtx, CompareGroupTable};
use super::faithful::FaithfulGroupTable;
use super::flat::{FlatGroupTable, FlatHasher};

/// The hash aggregation kernel (`TIDB_RS_HASHAGG_KERNEL`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HashAggKernel {
    /// The faithful port of Go's table (L1; `faithful`).
    Faithful,
    /// The flat group table (N6; `flat`, the default since step 3).
    #[default]
    Flat,
    /// Both on the same keys, the faithful kernel's result, disagreements logged (`compare`).
    Compare,
    /// As `Compare`, a disagreement fails the statement (`compare-strict`).
    CompareStrict,
}

impl FromStr for HashAggKernel {
    type Err = String;

    // glue: N6 step 2 (TIDB_RS_HASHAGG_KERNEL values, spec §4.4)
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "faithful" => Ok(HashAggKernel::Faithful),
            "flat" => Ok(HashAggKernel::Flat),
            "compare" => Ok(HashAggKernel::Compare),
            "compare-strict" => Ok(HashAggKernel::CompareStrict),
            other => Err(format!(
                "unknown hash aggregation kernel {other:?} (want faithful, flat, compare or compare-strict)"
            )),
        }
    }
}

/// The environment variable that selects the kernel (spec §4.4).
pub const HASHAGG_KERNEL_ENV: &str = "TIDB_RS_HASHAGG_KERNEL";

static KERNEL: OnceLock<Result<HashAggKernel, String>> = OnceLock::new();

thread_local! {
    /// Test hooks: the kernel and the hash seed of the hash aggregations opened on this thread.
    static TEST_KERNEL: Cell<Option<HashAggKernel>> = const { Cell::new(None) };
    static TEST_SEED: Cell<Option<u64>> = const { Cell::new(None) };
}

#[cfg(test)]
thread_local! {
    /// Test hook: the key whose new group the compare mode's flat table reports as existing.
    static TEST_HIDE_NEW_GROUP: std::cell::RefCell<Option<Vec<u8>>> =
        const { std::cell::RefCell::new(None) };
}

/// Parses a `TIDB_RS_HASHAGG_KERNEL` value; unset or empty is the default kernel.
// glue: N6 step 2 (kernel switch, spec §4.4)
pub(crate) fn parse_kernel_env(v: Option<&str>) -> Result<HashAggKernel, String> {
    match v {
        None | Some("") => Ok(HashAggKernel::default()),
        Some(v) => v
            .parse()
            .map_err(|e: String| format!("invalid {HASHAGG_KERNEL_ENV}: {e}")),
    }
}

/// The kernel a hash aggregation opened now uses: `TIDB_RS_HASHAGG_KERNEL`, read once per
/// process; an unknown value is an error.
// glue: N6 step 2 (kernel switch, spec §4.4)
pub fn hashagg_kernel() -> Result<HashAggKernel, String> {
    if let Some(k) = TEST_KERNEL.with(Cell::get) {
        return Ok(k);
    }
    KERNEL
        .get_or_init(|| parse_kernel_env(std::env::var(HASHAGG_KERNEL_ENV).ok().as_deref()))
        .clone()
}

/// Test hook: the kernel of the hash aggregations opened on this thread (`None`: the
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

/// Test hook: in the compare mode, the flat table of the hash aggregations opened on this
/// thread reports the new group of `key` as an existing one (`None`: no injected
/// disagreement).
// glue: N6 step 2 (test hook, spec §4.4: a disagreement is logged and fails compare-strict)
#[cfg(test)]
pub(crate) fn set_test_hide_new_group(key: Option<Vec<u8>>) {
    TEST_HIDE_NEW_GROUP.with(|c| *c.borrow_mut() = key);
}

/// The kernel of one statement: the kind, and for the flat table its hash seed (drawn when
/// `HashAggExec` is opened, shared by all its workers).
#[derive(Clone)]
pub(crate) enum KernelCtx {
    Faithful,
    Flat(FlatHasher),
    Compare(Arc<CompareCtx>),
}

impl KernelCtx {
    /// The kernel of a hash aggregation opened now, with seed 0 (tests).
    // glue: N6 step 2 (for tests)
    #[cfg(test)]
    pub(crate) fn current() -> Result<Self, String> {
        Ok(Self::with_seed(hashagg_kernel()?, 0))
    }

    // glue: N6 step 2 (per-statement kernel state)
    fn with_seed(kind: HashAggKernel, seed: u64) -> Self {
        match kind {
            HashAggKernel::Faithful => KernelCtx::Faithful,
            HashAggKernel::Flat => KernelCtx::Flat(FlatHasher::new(seed)),
            HashAggKernel::Compare => KernelCtx::Compare(Arc::new(CompareCtx::new(seed, false))),
            HashAggKernel::CompareStrict => {
                KernelCtx::Compare(Arc::new(CompareCtx::new(seed, true)))
            }
        }
    }

    /// The kind of the kernel.
    // glue: N6 step 2 (kernel switch)
    #[cfg(test)]
    pub(crate) fn kind(&self) -> HashAggKernel {
        match self {
            KernelCtx::Faithful => HashAggKernel::Faithful,
            KernelCtx::Flat(_) => HashAggKernel::Flat,
            KernelCtx::Compare(c) if c.strict => HashAggKernel::CompareStrict,
            KernelCtx::Compare(_) => HashAggKernel::Compare,
        }
    }

    /// The statement's kernel and a new random hash seed (`HashAggExec.Open`): reads the
    /// process-wide kernel, failing on an invalid `TIDB_RS_HASHAGG_KERNEL`.
    // glue: N6 step 2 (the statement's kernel and hash seed, spec §4.3 step 2, §4.4)
    pub(crate) fn open(&mut self) -> Result<(), String> {
        let kind = hashagg_kernel()?;
        if kind == HashAggKernel::Faithful {
            *self = KernelCtx::Faithful;
            return Ok(());
        }
        let seed = TEST_SEED
            .with(Cell::get)
            .unwrap_or_else(rand::random::<u64>);
        let reopen = matches!(self, KernelCtx::Compare(c) if c.opened);
        *self = Self::with_seed(kind, seed);
        if let KernelCtx::Compare(c) = self {
            if let Some(c) = Arc::get_mut(c) {
                c.opened = true;
                #[cfg(test)]
                {
                    c.hide_new_group = TEST_HIDE_NEW_GROUP.with(|k| k.borrow().clone());
                }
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
        Ok(())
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
    Faithful(FaithfulGroupTable),
    Flat(FlatGroupTable),
    Compare(CompareGroupTable),
}

impl KernelTable {
    /// An empty table of the statement's kernel allocating in `alloc`.
    // glue: N6 step 2 (kernel dispatch)
    pub(crate) fn new_in(alloc: ColAlloc, kernel: &KernelCtx) -> Self {
        match kernel {
            KernelCtx::Faithful => KernelTable::Faithful(FaithfulGroupTable::new_in(alloc, &())),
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
    Faithful(KernelParts<FaithfulGroupTable>),
    /// The flat tables and their key buffer.
    Flat(KernelParts<FlatGroupTable>, super::key_batch::KeyBatch),
    Compare(KernelParts<CompareGroupTable>),
}

impl Partitions {
    /// `n` empty tables of the statement's kernel allocating in `alloc`.
    // glue: N6 step 2 (kernel dispatch)
    pub(crate) fn new_in(kernel: &KernelCtx, n: usize, alloc: ColAlloc) -> Self {
        match kernel {
            KernelCtx::Faithful => Partitions::Faithful(KernelParts::new(n, &alloc, &())),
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
            Partitions::Faithful(p) => p.tables.len(),
            Partitions::Flat(p, _) => p.tables.len(),
            Partitions::Compare(p) => p.tables.len(),
        }
    }

    /// Drops the tables.
    // glue: N6 step 2 (kernel dispatch)
    pub(crate) fn clear(&mut self) {
        match self {
            Partitions::Faithful(p) => p.tables.clear(),
            Partitions::Flat(p, _) => p.tables.clear(),
            Partitions::Compare(p) => p.tables.clear(),
        }
    }

    /// Moves the tables out.
    // glue: N6 step 2 (kernel dispatch)
    pub(crate) fn take(&mut self) -> Vec<KernelTable> {
        match self {
            Partitions::Faithful(p) => p.tables.drain(..).map(KernelTable::Faithful).collect(),
            Partitions::Flat(p, _) => p.tables.drain(..).map(KernelTable::Flat).collect(),
            Partitions::Compare(p) => p.tables.drain(..).map(KernelTable::Compare).collect(),
        }
    }

    /// Whether every partition table is empty.
    // glue: D01.10 SP7 skip spill preparation when worker holds no groups
    pub(crate) fn is_empty(&self) -> bool {
        match self {
            Partitions::Faithful(p) => p.tables.iter().all(GroupTable::is_empty),
            Partitions::Flat(p, _) => p.tables.iter().all(GroupTable::is_empty),
            Partitions::Compare(p) => p.tables.iter().all(GroupTable::is_empty),
        }
    }

    /// Iterates every `(key, partial_results)` across all partition tables (`D01.10` SP7).
    // glue: D01.10 SP7 iterate all partition tables for spill serialization
    pub(crate) fn for_each_group<F>(&self, mut f: F) -> Result<(), tidb_base::Error>
    where
        F: FnMut(&[u8], &[crate::aggfuncs::PartialResult]) -> Result<(), tidb_base::Error>,
    {
        match self {
            Partitions::Faithful(p) => {
                for t in &p.tables {
                    t.for_each_group(&mut f)?;
                }
            }
            Partitions::Flat(p, _) => {
                for t in &p.tables {
                    t.for_each_group(&mut f)?;
                }
            }
            Partitions::Compare(p) => {
                for t in &p.tables {
                    t.for_each_group(&mut f)?;
                }
            }
        }
        Ok(())
    }

    /// Replaces every partition table with a fresh empty table in `alloc`, preserving
    /// `final_concurrency` (`D01.10` SP7 post-spill clear).
    // glue: D01.10 SP7 clear and reinitialize partialResultsMap after spilling
    pub(crate) fn reset_empty(&mut self, alloc: ColAlloc) {
        match self {
            Partitions::Faithful(p) => {
                for t in &mut p.tables {
                    *t = t.new_like(alloc.clone());
                }
            }
            Partitions::Flat(p, _) => {
                for t in &mut p.tables {
                    *t = t.new_like(alloc.clone());
                }
            }
            Partitions::Compare(p) => {
                for t in &mut p.tables {
                    *t = t.new_like(alloc.clone());
                }
            }
        }
    }
}
