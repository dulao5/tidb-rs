//! The N6 [`GroupTable`]: a flat group table (spec `specs/exceptions/N6-hashagg/spec.md` §4.3).
//!
//! ```text
//! FlatGroupTable {
//!     index:   HashTable<u32>     group ids only (4 bytes per slot)
//!     hashes:  [u64]              gid → full hash; reused by growth, partitioning and merges
//!     pages + locs                key bytes in 64 KiB pages (a bigger key gets its own page),
//!                                 KeyLoc = (page, offset, length) packed in 8 bytes
//!     results: [PartialResult]    the F partial results of a group side by side
//!     alloc:   ColAlloc           one allocator for the whole table
//! }
//! ```
//!
//! A row costs one 64-bit hash (foldhash with a per-statement seed) and one probe. Two keys are
//! the same group only when their bytes are equal; the stored hash is compared first as a
//! filter. Group ids are dense and in insertion order, so the table emits its groups in
//! first-appearance order (the single-threaded path's output order, like L1's `groupKeys`).
//!
//! The per-group columns (`hashes`, `locs`, `results`) are kept in blocks of 4096 groups
//! ([`Segs`]): the first block grows like a `Vec`, the next ones are allocated whole, so a
//! growing table never copies them and wastes at most one partly used block (a `Vec` that
//! doubles leaves up to half of its capacity unused and needs old + new while it grows). A
//! table being merged or emitted frees its blocks and key pages behind the cursor.
//! Every byte is allocated in the table's `ColAlloc`, so A1's `TrackedAlloc` accounts it.

use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;

use allocator_api2::vec::Vec as AllocVec;
use hashbrown::HashTable;
use hashbrown::hash_table::Entry;
use tidb_base::Error;
use tidb_chunk::ColAlloc;

use crate::aggfuncs::{AggFunc, PartialResult};

use super::super::agg_hash_executor::nil_agg_func;
use super::GroupTable;
use super::key_batch::KeyBatch;

/// Size of a key page; a key longer than this gets a page of its own.
pub(crate) const PAGE_SIZE: usize = 64 * 1024;

/// Groups per block of a per-group column.
const BLOCK_SHIFT: usize = 12;
const BLOCK_GROUPS: usize = 1 << BLOCK_SHIFT;
const BLOCK_MASK: usize = BLOCK_GROUPS - 1;

/// A per-group column: `width` values per group, in blocks of [`BLOCK_GROUPS`] groups.
struct Segs<T> {
    blocks: AllocVec<AllocVec<T, ColAlloc>, ColAlloc>,
    groups: usize,
    width: usize,
    /// Blocks before this one were released.
    released: usize,
}

impl<T> Segs<T> {
    // glue: N6 step 2 (blocked per-group column)
    fn new(alloc: &ColAlloc, width: usize) -> Self {
        Segs {
            blocks: AllocVec::new_in(alloc.clone()),
            groups: 0,
            width,
            released: 0,
        }
    }

    /// The block the next group goes to, with room for it. Only the first block grows
    /// (doubling, up to a whole block); the next ones are allocated whole.
    // glue: N6 step 2 (blocked per-group column)
    #[inline]
    fn tail(&mut self, alloc: &ColAlloc) -> &mut AllocVec<T, ColAlloc> {
        let b = self.groups >> BLOCK_SHIFT;
        let w = self.width;
        if b == self.blocks.len() {
            let cap = if b == 0 { w * 8 } else { w * BLOCK_GROUPS };
            self.blocks
                .push(AllocVec::with_capacity_in(cap, alloc.clone()));
        }
        let blk = &mut self.blocks[b];
        if blk.capacity() - blk.len() < w {
            let want = (blk.capacity() * 2)
                .max(blk.len() + w)
                .min(w * BLOCK_GROUPS);
            blk.reserve_exact(want - blk.len());
        }
        blk
    }

    /// Appends a group of width 1.
    // glue: N6 step 2 (blocked per-group column)
    #[inline]
    fn push(&mut self, alloc: &ColAlloc, v: T) {
        self.tail(alloc).push(v);
        self.groups += 1;
    }

    /// The value of group `g` (width 1).
    // glue: N6 step 2 (blocked per-group column)
    #[inline(always)]
    fn get(&self, g: usize) -> &T {
        &self.blocks[g >> BLOCK_SHIFT][g & BLOCK_MASK]
    }

    /// The values of group `g`.
    // glue: D01.10 SP7 immutable group slice for parallel HashAgg spill
    #[inline(always)]
    fn group(&self, g: usize) -> &[T] {
        let w = self.width;
        let o = (g & BLOCK_MASK) * w;
        &self.blocks[g >> BLOCK_SHIFT][o..o + w]
    }

    /// The values of group `g`.
    // glue: N6 step 2 (blocked per-group column)
    #[inline(always)]
    fn group_mut(&mut self, g: usize) -> &mut [T] {
        let w = self.width;
        let o = (g & BLOCK_MASK) * w;
        &mut self.blocks[g >> BLOCK_SHIFT][o..o + w]
    }

    /// Frees the blocks that hold only groups before `g`.
    // glue: N6 step 2 (blocked per-group column)
    fn release_before(&mut self, g: usize) {
        let end = (g >> BLOCK_SHIFT).min(self.blocks.len());
        while self.released < end {
            self.blocks[self.released] = AllocVec::new_in(ColAlloc::Global);
            self.released += 1;
        }
    }

    /// Bytes allocated (tests).
    // glue: N6 step 2 (for tests)
    #[cfg(test)]
    fn allocated(&self) -> usize {
        self.blocks.capacity() * std::mem::size_of::<AllocVec<T, ColAlloc>>()
            + self
                .blocks
                .iter()
                .map(|b| b.capacity() * std::mem::size_of::<T>())
                .sum::<usize>()
    }
}

/// Where a group's key bytes are: page (24 bits), offset in the page (16 bits) and length
/// (24 bits; [`KeyLoc::LEN_PAGE`] for a key that has its page to itself: its length is the
/// page's).
#[derive(Clone, Copy)]
struct KeyLoc(u64);

impl KeyLoc {
    const LEN_PAGE: u64 = (1 << 24) - 1;

    // glue: N6 step 2 (packed key location)
    fn new(page: usize, off: usize, len: usize) -> Result<KeyLoc, Error> {
        if page >= 1 << 24 {
            return Err(Error::plain(
                "internal error: more than 16777215 key pages in one hash aggregation table",
            ));
        }
        // An empty key may sit at the end of a full page; any offset reads it.
        let off = if len == 0 { 0 } else { off };
        debug_assert!(off < 1 << 16);
        let len = (len as u64).min(Self::LEN_PAGE);
        Ok(KeyLoc(((page as u64) << 40) | ((off as u64) << 24) | len))
    }

    // glue: N6 step 2 (packed key location)
    #[inline(always)]
    fn page(self) -> usize {
        (self.0 >> 40) as usize
    }
}

/// The per-statement hasher of the flat table: foldhash with the statement's seed, shared by
/// every worker so a key goes to the same final worker from every partial worker.
#[derive(Clone)]
pub(crate) struct FlatHasher {
    state: foldhash::fast::FixedState,
}

impl FlatHasher {
    // glue: N6 step 2 (the per-statement seeded hasher)
    pub(crate) fn new(seed: u64) -> Self {
        FlatHasher {
            state: foldhash::fast::FixedState::with_seed(seed),
        }
    }

    // glue: N6 step 2 (one 64-bit hash of a key)
    #[inline(always)]
    pub(crate) fn hash(&self, key: &[u8]) -> u64 {
        let mut h = self.state.build_hasher();
        h.write(key);
        h.finish()
    }
}

/// The hash the index sees. The partition takes the high 32 bits of the hash, so the keys of
/// one partition share a narrow range of them; hashbrown takes its 7-bit tag from the top
/// bits, so they are rotated to the bottom to keep the tags spread.
#[inline(always)]
fn table_hash(h: u64) -> u64 {
    h.rotate_left(32)
}

/// A freed partial result (a zero-sized box: no allocation).
#[inline(always)]
fn freed() -> PartialResult {
    Box::new(())
}

/// The key of group `g`.
#[inline(always)]
fn key_of<'a>(pages: &'a [AllocVec<u8, ColAlloc>], locs: &Segs<KeyLoc>, g: u32) -> &'a [u8] {
    let loc = locs.get(g as usize).0;
    let page = &pages[(loc >> 40) as usize];
    let off = ((loc >> 24) & 0xFFFF) as usize;
    let len = loc & KeyLoc::LEN_PAGE;
    if len == KeyLoc::LEN_PAGE {
        return page;
    }
    &page[off..off + len as usize]
}

/// The flat group table (spec §4.3).
pub(crate) struct FlatGroupTable {
    index: HashTable<u32, ColAlloc>,
    hashes: Segs<u64>,
    locs: Segs<KeyLoc>,
    pages: AllocVec<AllocVec<u8, ColAlloc>, ColAlloc>,
    /// F partial results per group (its width is F).
    results: Segs<PartialResult>,
    alloc: ColAlloc,
}

/// The groups of a flat table being merged or emitted: the table and the next group id.
pub(crate) struct FlatGroups {
    table: FlatGroupTable,
    next: usize,
    /// Key pages before this one were released.
    released_pages: usize,
}

impl FlatGroups {
    /// Frees what holds only groups before the cursor: blocks of the per-group columns and
    /// key pages.
    // glue: N6 step 2 (progressive release of a merged or emitted table)
    fn release_behind(&mut self) {
        let t = &mut self.table;
        let first_page = if self.next < t.locs.groups {
            t.locs.get(self.next).page()
        } else {
            t.pages.len()
        };
        while self.released_pages < first_page.min(t.pages.len()) {
            t.pages[self.released_pages] = AllocVec::new_in(ColAlloc::Global);
            self.released_pages += 1;
        }
        t.hashes.release_before(self.next);
        t.locs.release_before(self.next);
        t.results.release_before(self.next);
    }
}

impl FlatGroupTable {
    /// An empty table allocating in `alloc`.
    // glue: N6 step 2 (flat table)
    pub(crate) fn new(alloc: ColAlloc) -> Self {
        FlatGroupTable {
            index: HashTable::new_in(alloc.clone()),
            hashes: Segs::new(&alloc, 1),
            locs: Segs::new(&alloc, 1),
            pages: AllocVec::new_in(alloc.clone()),
            results: Segs::new(&alloc, 0),
            alloc,
        }
    }

    /// The key bytes of group `g`.
    // glue: N6 step 2 (flat table)
    pub(crate) fn key(&self, g: u32) -> &[u8] {
        key_of(&self.pages, &self.locs, g)
    }

    /// The group id of the next new group, or an internal error past `u32::MAX - 1` groups.
    // glue: N6 step 2 (u32 group ids, spec §4.3)
    fn next_gid(groups: usize) -> Result<u32, Error> {
        match u32::try_from(groups) {
            Ok(g) if g < u32::MAX => Ok(g),
            _ => Err(Error::plain(
                "internal error: more than 4294967294 groups in one hash aggregation partition",
            )),
        }
    }

    /// Appends `key` to the key pages. The first page grows like a `Vec` up to
    /// [`PAGE_SIZE`]; later pages are allocated at that size; a longer key gets its own page.
    // glue: N6 step 2 (the paged key arena, spec §4.3 and §8)
    fn push_key(
        pages: &mut AllocVec<AllocVec<u8, ColAlloc>, ColAlloc>,
        alloc: &ColAlloc,
        key: &[u8],
    ) -> Result<KeyLoc, Error> {
        let len = key.len();
        if len > PAGE_SIZE {
            let mut p = AllocVec::with_capacity_in(len, alloc.clone());
            p.extend_from_slice(key);
            pages.push(p);
            return KeyLoc::new(pages.len() - 1, 0, KeyLoc::LEN_PAGE as usize);
        }
        let need_page = match pages.last() {
            None => true,
            Some(p) => p.len() + len > PAGE_SIZE,
        };
        if need_page {
            let cap = if pages.is_empty() {
                len.max(256)
            } else {
                PAGE_SIZE
            };
            pages.push(AllocVec::with_capacity_in(cap, alloc.clone()));
        }
        let page = pages.len() - 1;
        let p = pages.last_mut().expect("a page was pushed");
        if p.capacity() - p.len() < len {
            // Only the first page grows: doubling, up to one page.
            let want = (p.capacity() * 2).max(p.len() + len).min(PAGE_SIZE);
            p.reserve_exact(want - p.len());
        }
        let off = p.len();
        p.extend_from_slice(key);
        KeyLoc::new(page, off, len)
    }

    /// The group of `key` (hash `hash`), inserting it with `agg_funcs`' fresh partial results
    /// when new.
    // go-exception: EXC-N6 HashAggPartialWorker.getPartialResultsOfEachRow (one probe per row on the full hash, spec §4.3 step 4)
    // go-exception: EXC-N6 HashAggExec.getPartialResults (the single-threaded path's lookup in the flat table)
    #[inline]
    fn find_or_insert(
        &mut self,
        key: &[u8],
        hash: u64,
        agg_funcs: &[Option<Arc<dyn AggFunc>>],
    ) -> Result<(u32, bool), Error> {
        let FlatGroupTable {
            index,
            hashes,
            locs,
            pages,
            results,
            alloc,
        } = self;
        let entry = index.entry(
            table_hash(hash),
            |&g| *hashes.get(g as usize) == hash && key_of(pages, locs, g) == key,
            |&g| table_hash(*hashes.get(g as usize)),
        );
        match entry {
            Entry::Occupied(e) => Ok((*e.get(), false)),
            Entry::Vacant(v) => {
                let gid = Self::next_gid(hashes.groups)?;
                let loc = Self::push_key(pages, alloc, key)?;
                if results.groups == 0 {
                    results.width = agg_funcs.len();
                }
                // The functions' allocations in order; a nil function fails before the group
                // is inserted (as L1's insert_new_group).
                let blk = results.tail(alloc);
                let base = blk.len();
                for af in agg_funcs {
                    match nil_agg_func(af) {
                        Ok(f) => blk.push(f.alloc_partial_result()),
                        Err(err) => {
                            blk.truncate(base);
                            return Err(err);
                        }
                    }
                }
                results.groups += 1;
                hashes.push(alloc, hash);
                locs.push(alloc, loc);
                v.insert(gid);
                Ok((gid, true))
            }
        }
    }

    /// Bytes allocated by the table (tests).
    // glue: N6 step 2 (flat table size, for tests)
    #[cfg(test)]
    pub(crate) fn allocated_bytes(&self) -> usize {
        self.index.allocation_size()
            + self.hashes.allocated()
            + self.locs.allocated()
            + self.pages.iter().map(|p| p.capacity()).sum::<usize>()
            + self.pages.capacity() * std::mem::size_of::<AllocVec<u8, ColAlloc>>()
            + self.results.allocated()
    }

    /// The number of key pages (tests).
    // glue: N6 step 2 (flat table, for tests)
    #[cfg(test)]
    pub(crate) fn num_pages(&self) -> usize {
        self.pages.len()
    }
}

impl GroupTable for FlatGroupTable {
    type Ctx = FlatHasher;
    type Gid = u32;
    type KeyBuf = KeyBatch;
    type MergeSrc = FlatGroups;
    type EmitSrc = FlatGroups;
    const ORDERED: bool = true;

    // glue: N6 step 2 (flat table)
    fn new_in(alloc: ColAlloc, _ctx: &FlatHasher) -> Self {
        Self::new(alloc)
    }

    // glue: N6 step 2 (flat table)
    fn new_like(&self, alloc: ColAlloc) -> Self {
        Self::new(alloc)
    }

    // glue: N6 step 2 (flat table)
    fn is_empty(&self) -> bool {
        self.hashes.groups == 0
    }

    // glue: N6 step 2 (flat table)
    fn group_count(&self) -> usize {
        self.hashes.groups
    }

    // glue: N6 step 2 (one foldhash per row, spec §4.3 step 2)
    #[inline(always)]
    fn hash_key(ctx: &FlatHasher, key: &[u8]) -> u64 {
        ctx.hash(key)
    }

    // go-exception: EXC-N6 HashAggPartialWorker.getPartialResultsOfEachRow (multiply-shift partition of the high 32 hash bits instead of murmur3 % n, spec §4.3 step 3)
    #[inline(always)]
    fn partition(_key: &[u8], hash: u64, n: usize) -> usize {
        (((hash >> 32) * n as u64) >> 32) as usize
    }

    // glue: N6 step 2 (flat table: lookup without insert, the single-threaded spill mode)
    #[inline]
    fn find(&mut self, key: &[u8], hash: u64) -> Option<u32> {
        let FlatGroupTable {
            index,
            hashes,
            locs,
            pages,
            ..
        } = self;
        index
            .find(table_hash(hash), |&g| {
                *hashes.get(g as usize) == hash && key_of(pages, locs, g) == key
            })
            .copied()
    }

    // glue: N6 step 2 (flat table)
    #[inline]
    fn find_or_insert_new(
        &mut self,
        key: &[u8],
        hash: u64,
        agg_funcs: &[Option<Arc<dyn AggFunc>>],
        _cap: usize,
    ) -> Result<(u32, bool), Error> {
        self.find_or_insert(key, hash, agg_funcs)
    }

    // glue: N6 step 2 (flat table: the F partial results of a group)
    #[inline(always)]
    fn results_mut(&mut self, gid: u32, _key: &[u8]) -> &mut [PartialResult] {
        self.results.group_mut(gid as usize)
    }

    // go-exception: EXC-N6 HashAggPartialWorker.shuffleIntermData (the whole table moves to the final worker, spec §4.3)
    fn into_merge_src(mut self) -> FlatGroups {
        // A source is only iterated: its index is freed now.
        self.index = HashTable::new_in(ColAlloc::Global);
        FlatGroups {
            table: self,
            next: 0,
            released_pages: 0,
        }
    }

    // glue: N6 step 2 (flat table: groups not merged yet)
    fn merge_src_len(src: &FlatGroups) -> usize {
        src.table.hashes.groups - src.next
    }

    // go-exception: EXC-N6 HashAggFinalWorker.mergeInputIntoResultMap (in group order with the source's stored hashes, moving the partial results of new groups, spec §4.3)
    fn merge_step<F>(
        &mut self,
        src: &mut FlatGroups,
        budget: usize,
        mut merge: F,
    ) -> Result<usize, Error>
    where
        F: FnMut(&mut [PartialResult], &mut [PartialResult]) -> Result<(), Error>,
    {
        let start = src.next;
        let end = src.table.hashes.groups.min(start.saturating_add(budget));
        let s = &mut src.table;
        if self.results.groups == 0 {
            self.results.width = s.results.width;
        }
        debug_assert_eq!(self.results.width, s.results.width);
        let FlatGroupTable {
            index,
            hashes,
            locs,
            pages,
            results,
            alloc,
        } = self;
        for g in start..end {
            src.next = g + 1;
            let hash = *s.hashes.get(g);
            let key = key_of(&s.pages, &s.locs, g as u32);
            let entry = index.entry(
                table_hash(hash),
                |&d| *hashes.get(d as usize) == hash && key_of(pages, locs, d) == key,
                |&d| table_hash(*hashes.get(d as usize)),
            );
            match entry {
                Entry::Occupied(e) => {
                    let d = *e.get() as usize;
                    merge(s.results.group_mut(g), results.group_mut(d))?;
                }
                Entry::Vacant(v) => {
                    let gid = Self::next_gid(hashes.groups)?;
                    let loc = Self::push_key(pages, alloc, key)?;
                    let blk = results.tail(alloc);
                    for r in s.results.group_mut(g) {
                        blk.push(std::mem::replace(r, freed()));
                    }
                    results.groups += 1;
                    hashes.push(alloc, hash);
                    locs.push(alloc, loc);
                    v.insert(gid);
                }
            }
        }
        src.release_behind();
        Ok(end - start)
    }

    // glue: N6 step 2 (flat table: emission in group order; the index, hashes and keys are freed now)
    fn into_emit_src(mut self) -> FlatGroups {
        let groups = self.hashes.groups;
        self.index = HashTable::new_in(ColAlloc::Global);
        self.hashes = Segs::new(&ColAlloc::Global, 1);
        self.hashes.groups = groups;
        self.locs = Segs::new(&ColAlloc::Global, 1);
        self.pages = AllocVec::new_in(ColAlloc::Global);
        FlatGroups {
            table: self,
            next: 0,
            released_pages: 0,
        }
    }

    // glue: N6 step 2 (flat table: groups not emitted yet)
    fn emit_src_len(src: &FlatGroups) -> usize {
        src.table.hashes.groups - src.next
    }

    // go-exception: EXC-N6 HashAggFinalWorker.generateResultAndSend (emits in group order and frees each group's partial results, spec §4.3)
    // go-exception: EXC-N6 HashAggExec.unparallelExec (the output loop: group order is first-appearance order)
    fn emit_step<F>(
        src: &mut FlatGroups,
        budget: usize,
        mut emit: F,
    ) -> Result<(usize, bool), Error>
    where
        F: FnMut(&mut [PartialResult]) -> Result<bool, Error>,
    {
        let len = src.table.hashes.groups;
        let mut n = 0;
        let mut full = false;
        while n < budget && src.next < len {
            let g = src.next;
            src.next += 1;
            n += 1;
            let rs = src.table.results.group_mut(g);
            let stop = emit(rs)?;
            for r in rs {
                *r = freed();
            }
            if stop {
                full = true;
                break;
            }
        }
        src.table.results.release_before(src.next);
        Ok((n, full))
    }

    // glue: D01.10 SP7 iterate flat-table groups for parallel HashAgg spill
    fn for_each_group<F>(&self, mut f: F) -> Result<(), Error>
    where
        F: FnMut(&[u8], &[PartialResult]) -> Result<(), Error>,
    {
        for g in 0..self.hashes.groups {
            let key = key_of(&self.pages, &self.locs, g as u32);
            f(key, self.results.group(g))?;
        }
        Ok(())
    }

    // glue: N6 step 2 (flat table)
    fn clear_and_shrink(&mut self) {
        *self = Self::new(self.alloc.clone());
    }
}
