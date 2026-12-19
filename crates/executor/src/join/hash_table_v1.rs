//! go-file: pkg/executor/join/hash_table_v1.go
//!
//! The hash table of hash join v1: the build side's rows in a `RowContainer` and, for each
//! join key hash, a linked list of row pointers (spec `specs/D12.6-hash-join/spec.md` §4.4,
//! §4.7, §4.8).
//!
//! Mapping:
//! - `*entry` is an [`EntryRef`]: the index of the entry in the `entryStore` (the slice in the
//!   high 32 bits, the position in the low 32 bits; `nil` is [`EntryRef::NIL`]). `Get`
//!   returns the reference, [`BaseHashTable::entry`] reads the entry (L2).
//! - The build owns the container: `PutChunkSelected` takes `&mut self` and the hash table
//!   and the rows are shared with the probe workers' shallow copies (`Arc`) after the build
//!   (spec §4.4). A write while a copy is alive is an internal error.
//! - Memory (A1, spec §4.7): the shard maps and the entry slices are allocated in a
//!   `TrackedAlloc` on `memTracker`; Go's `Consume(GetAndCleanMemoryDelta())` at the end of
//!   `PutChunkSelected` becomes `flush` + `checkpoint` (the delta is still computed, not
//!   consumed). The short-lived estimates of `GetMatchedRowsAndPtrs` are consumed as in Go.
//! - Spill (`D01.10` SP8): `row_container` supports write-phase async spill and read-only
//!   background spill; `chk_buf` batches disk-restored rows during probing and accounts
//!   per-probe buffer growth on `mem_tracker` via `chk_buf_size_for_one_probe`.

// Go identifiers for the constants (M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Instant;

use allocator_api2::vec::Vec as AVec;
use parking_lot::Mutex;
use tidb_base::Error;
use tidb_base::bitmap::{ConcurrentBitmap, new_concurrent_bitmap};
use tidb_base::gostd::fnv;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::list::{List, RowPtr};
use tidb_chunk::row::{Row, RowHandle};
use tidb_chunk::row_container::{ContainerRow, RowContainer, SpillDiskAction, new_row_container};
use tidb_codec::codec;
use tidb_kv::hack::{GoLayout, MemAwareMap, new_mem_aware_map_in};
use tidb_memory::TrackedAlloc;
use tidb_memory::tracker::{LabelForRowContainer, Tracker, new_tracker};
use tidb_parser::types::FieldType;
use tidb_runtime::BlockingPool;
use tidb_types::context::Context as TypeContext;

use super::concurrent_map::{ConcurrentMap, ConcurrentMapShared, new_concurrent_map};
use super::hash_join_base::HashStatistic;

/// hashContext keeps the needed hash context of a db table in hash join.
#[derive(Debug, Default)]
pub struct HashContext {
    /// allTypes one-to-one correspondence with keyColIdx
    pub all_types: Vec<FieldType>,
    pub key_col_idx: Vec<usize>,
    pub na_key_col_idx: Vec<usize>,
    pub buf: Vec<u8>,
    pub hash_vals: Vec<fnv::Sum64>,
    pub has_null: Vec<bool>,
    pub na_has_null: Vec<bool>,
    pub na_col_null_bit_map: Vec<ConcurrentBitmap>,
}

impl HashContext {
    // go: HashContext.InitHash L1
    pub fn init_hash(&mut self, rows: usize) {
        if self.buf.is_empty() {
            self.buf = vec![0; 1];
        }

        if self.hash_vals.len() < rows {
            self.has_null = vec![false; rows];
            self.hash_vals = (0..rows).map(|_| fnv::new64()).collect();
        } else {
            for i in 0..rows {
                self.has_null[i] = false;
                self.hash_vals[i].reset();
            }
        }
        if !self.na_key_col_idx.is_empty() {
            if self.na_col_null_bit_map.len() < rows {
                self.na_has_null = vec![false; rows];
                self.na_col_null_bit_map = (0..rows)
                    .map(|_| new_concurrent_bitmap(self.na_key_col_idx.len()))
                    .collect();
            } else {
                for i in 0..rows {
                    self.na_has_null[i] = false;
                    self.na_col_null_bit_map[i].reset(self.na_key_col_idx.len());
                }
            }
        }
    }

    /// The key description without the buffers (Go's shallow copies share the `*HashContext`;
    /// after the build only these fields are read, spec §4.4).
    // glue: the shared part of *HashContext for a shallow copy
    fn clone_keys(&self) -> HashContext {
        HashContext {
            all_types: self.all_types.clone(),
            key_col_idx: self.key_col_idx.clone(),
            na_key_col_idx: self.na_key_col_idx.clone(),
            ..HashContext::default()
        }
    }
}

/// hashNANullBucket stores the null-key rows of a null-aware anti join.
#[derive(Debug, Default)]
pub struct HashNaNullBucket {
    pub entries: Vec<NaEntry>,
}

/// hashRowContainer handles the rows and the hash map of a table.
/// NOTE: a hashRowContainer may be shallow copied by the invoker, define all the
/// member attributes as pointer type to avoid unexpected problems.
#[derive(Debug)]
pub struct HashRowContainer {
    type_ctx: TypeContext,
    h_ctx: HashContext,
    pub(crate) stat: Arc<HashStatistic>,

    /// hashTable stores the map of hashKey and RowPtr
    hash_table: Arc<dyn BaseHashTable>,
    /// hashNANullBucket stores the rows with any null value in NAAJ join key columns.
    /// After build process, NANUllBucket is read only here for multi probe worker.
    pub hash_na_null_bucket: Option<Arc<HashNaNullBucket>>,

    row_container: RowContainer,
    mem_tracker: Arc<Tracker>,
    /// The allocator of the hash table (A1).
    alloc: TrackedAlloc,

    /// chkBuf buffers rows read from disk when rowContainer is spilled. Each probe worker's
    /// shallow copy owns its own uncontended buffer.
    chk_buf: Mutex<Option<Chunk>>,
    chk_buf_size_for_one_probe: AtomicI64,
}

/// newHashRowContainer
///
/// Go reads the max chunk size and the statement context from the session; they are passed
/// in (N2).
// go: newHashRowContainer L2 (session values passed in, N2; the hash table in a TrackedAlloc, A1)
pub fn new_hash_row_container(
    type_ctx: TypeContext,
    max_chunk_size: usize,
    h_ctx: HashContext,
    all_types: Vec<FieldType>,
) -> HashRowContainer {
    let rc = new_row_container(all_types, max_chunk_size);
    let mem_tracker = new_tracker(LabelForRowContainer, -1);
    let alloc = TrackedAlloc::new(Arc::clone(&mem_tracker));
    let hash_na_null_bucket = if !h_ctx.na_key_col_idx.is_empty() {
        Some(Arc::new(HashNaNullBucket::default()))
    } else {
        None
    };
    let c = HashRowContainer {
        type_ctx,
        h_ctx,
        stat: Arc::new(HashStatistic::default()),
        hash_table: Arc::new(new_concurrent_map_hash_table(&alloc)),
        hash_na_null_bucket,
        row_container: rc,
        mem_tracker,
        alloc,
        chk_buf: Mutex::new(None),
        chk_buf_size_for_one_probe: AtomicI64::new(0),
    };
    // A fresh tracker has no parent: attaching it cannot fail.
    let _ = c
        .row_container
        .get_mem_tracker()
        .attach_to(c.get_mem_tracker());
    c
}

/// signalCheckpointForJoinMask indicates the times of row probe that a signal detection will be triggered.
const signalCheckpointForJoinMask: usize = (1 << 17) - 1;

/// rowSize is the size of Row.
const rowSize: i64 = 16;

/// rowPtrSize is the size of RowPtr.
const rowPtrSize: i64 = 8;

impl HashRowContainer {
    /// ShallowCopy deep copies a hashRowContainer: the hash table, the rows, the trackers and
    /// the statistics are shared (`Arc`); the hash context keeps only the key description
    /// (spec §4.4).
    // go: hashRowContainer.ShallowCopy L2 (the hash context's buffers are not shared, see the comment)
    pub fn shallow_copy(&self) -> HashRowContainer {
        HashRowContainer {
            type_ctx: self.type_ctx.clone(),
            h_ctx: self.h_ctx.clone_keys(),
            stat: Arc::clone(&self.stat),
            hash_table: Arc::clone(&self.hash_table),
            hash_na_null_bucket: self.hash_na_null_bucket.as_ref().map(Arc::clone),
            row_container: self.row_container.shallow_copy_with_new_mutex(),
            mem_tracker: Arc::clone(&self.mem_tracker),
            alloc: self.alloc.clone(),
            chk_buf: Mutex::new(None),
            chk_buf_size_for_one_probe: AtomicI64::new(0),
        }
    }

    /// Zero-TOCTOU per-batch in-memory snapshot for `ProbeWorkerV1` (spec §3.4(2)).
    ///
    /// Returns `Ok(Some(Arc<List>))` when the build-side container is in memory so the probe
    /// batch can borrow `Row<'_>` directly with zero per-row locking or allocation, `Ok(None)`
    /// when spilled to disk, or `Err` on `spill_error` / closed.
    // glue: per-batch in-memory snapshot accessor (spec §3.4(2))
    pub fn try_snapshot_in_memory(&self) -> Result<Option<Arc<List>>, Error> {
        self.row_container.try_snapshot_in_memory()
    }

    /// Zero-lock borrowed variant of [`Self::get_matched_rows`] operating on a per-batch
    /// in-memory `List` snapshot.
    // glue: in-memory borrowed fast path of hashRowContainer.GetMatchedRows
    pub fn get_matched_rows_in_memory<'a>(
        &self,
        list: &'a List,
        probe_key: u64,
        probe_row: Row<'_>,
        h_ctx: &HashContext,
        matched: &mut Vec<Row<'a>>,
        inner_ptrs: &mut Vec<RowPtr>,
    ) -> Result<(), Error> {
        let mut dummy_ptrs = Vec::new();
        self.get_matched_rows_and_ptrs_in_memory(
            list,
            probe_key,
            probe_row,
            h_ctx,
            matched,
            &mut dummy_ptrs,
            false,
            inner_ptrs,
        )
    }

    /// Zero-lock borrowed variant of [`Self::get_one_matched_row`] operating on a per-batch
    /// in-memory `List` snapshot.
    // glue: in-memory borrowed fast path of hashRowContainer.GetOneMatchedRow
    pub fn get_one_matched_row_in_memory<'a>(
        &self,
        list: &'a List,
        probe_key: u64,
        probe_row: Row<'_>,
        h_ctx: &HashContext,
    ) -> Result<Option<Row<'a>>, Error> {
        let mut inner_entry = self.hash_table.get(probe_key);
        while !inner_entry.is_nil() {
            let e = self.hash_table.entry(inner_entry);
            let matched_row = list.get_row(e.ptr);
            if self.match_join_key(matched_row, probe_row, h_ctx)? {
                return Ok(Some(matched_row));
            }
            self.stat.probe_collision.fetch_add(1, Ordering::Relaxed);
            inner_entry = e.next;
        }
        Ok(None)
    }

    /// Zero-lock borrowed variant of [`Self::get_all_matched_rows`] operating on a per-batch
    /// in-memory `List` snapshot.
    #[allow(clippy::too_many_arguments)]
    // glue: in-memory borrowed fast path of hashRowContainer.GetAllMatchedRows
    pub fn get_all_matched_rows_in_memory<'a>(
        &self,
        list: &'a List,
        probe_h_ctx: &HashContext,
        probe_side_row: Row<'_>,
        probe_key_null_bits: Option<&ConcurrentBitmap>,
        matched: &mut Vec<Row<'a>>,
        inner_ptrs: &mut Vec<RowPtr>,
        need_check_build_col_pos: &mut Vec<usize>,
        need_check_probe_col_pos: &mut Vec<usize>,
        need_check_build_types: &mut Vec<FieldType>,
        need_check_probe_types: &mut Vec<FieldType>,
    ) -> Result<(), Error> {
        inner_ptrs.clear();
        self.hash_table.iter(&mut |_, e| {
            let mut entry_addr = e;
            while !entry_addr.is_nil() {
                let en = self.hash_table.entry(entry_addr);
                inner_ptrs.push(en.ptr);
                entry_addr = en.next;
            }
        });
        matched.clear();
        if inner_ptrs.is_empty() {
            return Ok(());
        }
        let multi = probe_key_null_bits.is_some() && probe_h_ctx.na_key_col_idx.len() > 1;
        if let Some(bits) = probe_key_null_bits
            && probe_h_ctx.na_key_col_idx.len() > 1
        {
            need_check_probe_col_pos.clear();
            need_check_build_col_pos.clear();
            need_check_build_types.clear();
            need_check_probe_types.clear();
            let key_col_len = self.h_ctx.na_key_col_idx.len();
            for i in 0..key_col_len {
                if bits.unsafe_is_set(i as isize) {
                    continue;
                }
                need_check_build_col_pos.push(self.h_ctx.na_key_col_idx[i]);
                need_check_build_types.push(self.h_ctx.all_types[i].clone());
                need_check_probe_col_pos.push(probe_h_ctx.na_key_col_idx[i]);
                need_check_probe_types.push(probe_h_ctx.all_types[i].clone());
            }
        }
        for &ptr in inner_ptrs.iter() {
            let may_matched_row = list.get_row(ptr);
            if multi {
                let ok = codec::equal_chunk_row(
                    &self.type_ctx,
                    may_matched_row,
                    need_check_build_types,
                    need_check_build_col_pos,
                    probe_side_row,
                    need_check_probe_types,
                    need_check_probe_col_pos,
                )?;
                if !ok {
                    continue;
                }
            }
            matched.push(may_matched_row);
        }
        Ok(())
    }

    /// Zero-lock borrowed variant of [`Self::get_null_bucket_rows`] operating on a per-batch
    /// in-memory `List` snapshot.
    #[allow(clippy::too_many_arguments)]
    // glue: in-memory borrowed fast path of hashRowContainer.GetNullBucketRows
    pub fn get_null_bucket_rows_in_memory<'a>(
        &self,
        list: &'a List,
        probe_h_ctx: &HashContext,
        probe_side_row: Row<'_>,
        probe_key_null_bits: Option<&ConcurrentBitmap>,
        matched: &mut Vec<Row<'a>>,
        need_check_build_col_pos: &mut Vec<usize>,
        need_check_probe_col_pos: &mut Vec<usize>,
        need_check_build_types: &mut Vec<FieldType>,
        need_check_probe_types: &mut Vec<FieldType>,
    ) -> Result<(), Error> {
        matched.clear();
        let Some(bucket) = self.hash_na_null_bucket.as_ref() else {
            return Ok(());
        };
        let key_col_len = self.h_ctx.na_key_col_idx.len();
        for null_entry in &bucket.entries {
            let may_matched_row = list.get_row(null_entry.ptr);
            need_check_probe_col_pos.clear();
            need_check_build_col_pos.clear();
            need_check_build_types.clear();
            need_check_probe_types.clear();
            if let Some(bits) = probe_key_null_bits {
                for i in 0..key_col_len {
                    if bits.unsafe_is_set(i as isize)
                        || null_entry.null_bit_map.unsafe_is_set(i as isize)
                    {
                        continue;
                    }
                    need_check_build_col_pos.push(self.h_ctx.na_key_col_idx[i]);
                    need_check_build_types.push(self.h_ctx.all_types[i].clone());
                    need_check_probe_col_pos.push(probe_h_ctx.na_key_col_idx[i]);
                    need_check_probe_types.push(probe_h_ctx.all_types[i].clone());
                }
                let ok = codec::equal_chunk_row(
                    &self.type_ctx,
                    may_matched_row,
                    need_check_build_types,
                    need_check_build_col_pos,
                    probe_side_row,
                    need_check_probe_types,
                    need_check_probe_col_pos,
                )?;
                if !ok {
                    continue;
                }
            } else {
                for i in 0..key_col_len {
                    if null_entry.null_bit_map.unsafe_is_set(i as isize) {
                        continue;
                    }
                    need_check_build_col_pos.push(self.h_ctx.na_key_col_idx[i]);
                    need_check_build_types.push(self.h_ctx.all_types[i].clone());
                    need_check_probe_col_pos.push(probe_h_ctx.na_key_col_idx[i]);
                    need_check_probe_types.push(probe_h_ctx.all_types[i].clone());
                }
                let ok = codec::equal_chunk_row(
                    &self.type_ctx,
                    may_matched_row,
                    need_check_build_types,
                    need_check_build_col_pos,
                    probe_side_row,
                    need_check_probe_types,
                    need_check_probe_col_pos,
                )?;
                if !ok {
                    continue;
                }
            }
            matched.push(may_matched_row);
        }
        Ok(())
    }

    /// Zero-lock borrowed variant of [`Self::get_matched_rows_and_ptrs`] operating on a
    /// per-batch in-memory `List` snapshot and reusable scratch buffers.
    #[allow(clippy::too_many_arguments)]
    // glue: in-memory borrowed fast path of hashRowContainer.GetMatchedRowsAndPtrs
    pub fn get_matched_rows_and_ptrs_in_memory<'a>(
        &self,
        list: &'a List,
        probe_key: u64,
        probe_row: Row<'_>,
        h_ctx: &HashContext,
        matched: &mut Vec<Row<'a>>,
        matched_ptrs: &mut Vec<RowPtr>,
        need_ptr: bool,
        inner_ptrs: &mut Vec<RowPtr>,
    ) -> Result<(), Error> {
        let mut entry = self.hash_table.get(probe_key);
        if entry.is_nil() {
            matched.clear();
            matched_ptrs.clear();
            return Ok(());
        }
        inner_ptrs.clear();
        while !entry.is_nil() {
            let e = self.hash_table.entry(entry);
            inner_ptrs.push(e.ptr);
            entry = e.next;
        }
        matched.clear();
        matched_ptrs.clear();

        let mut matched_data_size =
            matched.capacity() as i64 * rowSize + matched_ptrs.capacity() as i64 * rowPtrSize;
        let need_track_mem_usage = inner_ptrs.capacity() > signalCheckpointForJoinMask;
        let mut mem_delta: i64 = 0;
        let inner_ptrs_size = inner_ptrs.capacity() as i64 * rowPtrSize;

        let r = (|| {
            let prev_buf = self.chk_buf_size_for_one_probe.load(Ordering::Relaxed);
            if prev_buf != 0 {
                self.mem_tracker.consume(-prev_buf)?;
                self.chk_buf_size_for_one_probe.store(0, Ordering::Relaxed);
            }
            if need_track_mem_usage {
                self.mem_tracker.consume(inner_ptrs_size)?;
            }

            for (i, &ptr) in inner_ptrs.iter().enumerate() {
                let matched_row = list.get_row(ptr);
                let ok = self.match_join_key(matched_row, probe_row, h_ctx)?;
                if need_track_mem_usage
                    && (i & signalCheckpointForJoinMask == signalCheckpointForJoinMask)
                {
                    mem_delta += matched.capacity() as i64 * rowSize
                        + matched_ptrs.capacity() as i64 * rowPtrSize
                        - matched_data_size;
                    matched_data_size = matched.capacity() as i64 * rowSize
                        + matched_ptrs.capacity() as i64 * rowPtrSize;
                    self.mem_tracker.consume(mem_delta + 1)?;
                    mem_delta = 0;
                }
                if !ok {
                    self.stat.probe_collision.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                matched.push(matched_row);
                if need_ptr {
                    matched_ptrs.push(ptr);
                }
            }
            Ok::<(), Error>(())
        })();
        let mut first_err = r.err();
        if need_track_mem_usage && let Err(e) = self.mem_tracker.consume(-inner_ptrs_size) {
            first_err.get_or_insert(e);
        }
        if let Err(e) = self.mem_tracker.consume(mem_delta) {
            first_err.get_or_insert(e);
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// GetMatchedRows get matched rows from probeRow. It can be called
    /// in multiple goroutines while each goroutine should keep its own
    /// h and buf.
    // go: hashRowContainer.GetMatchedRows L1
    pub fn get_matched_rows(
        &self,
        probe_key: u64,
        probe_row: Row<'_>,
        h_ctx: &HashContext,
        matched: Vec<RowHandle>,
    ) -> Result<Vec<RowHandle>, Error> {
        let (matched_rows, _) = self.get_matched_rows_and_ptrs(
            probe_key,
            probe_row,
            h_ctx,
            matched,
            Vec::new(),
            false,
        )?;
        Ok(matched_rows)
    }

    /// GetOneMatchedRow get one matched row from probeRow.
    // go: hashRowContainer.GetOneMatchedRow L2 (guards nil chkBuf reset on in-memory path; batches disk reads in worker-local chkBuf)
    pub fn get_one_matched_row(
        &self,
        probe_key: u64,
        probe_row: Row<'_>,
        h_ctx: &HashContext,
    ) -> Result<Option<RowHandle>, Error> {
        let mut inner_entry = self.hash_table.get(probe_key);
        if inner_entry.is_nil() {
            return Ok(None);
        }

        let mut buf = self.chk_buf.lock().take();
        if let Some(chk) = &mut buf {
            chk.reset();
        }
        let mut capacity: usize = 0;
        let mut disk_reads: usize = 0;

        while !inner_entry.is_nil() {
            let e = self.hash_table.entry(inner_entry);
            let ptr = e.ptr;
            match self
                .row_container
                .get_row_and_append_to_chunk_if_in_disk(ptr, buf.take())?
            {
                ContainerRow::InMemory { row, chk } => {
                    buf = chk;
                    if self.match_join_key(row.row(), probe_row, h_ctx)? {
                        *self.chk_buf.lock() = buf;
                        return Ok(Some(row));
                    }
                }
                ContainerRow::InDisk { row_idx, mut chk } => {
                    if self.match_join_key(chk.get_row(row_idx), probe_row, h_ctx)? {
                        return Ok(Some(RowHandle::new(Arc::new(chk), row_idx)));
                    }
                    if capacity == 0 {
                        capacity = chk.capacity().max(128);
                    }
                    disk_reads += 1;
                    if disk_reads.is_multiple_of(capacity) {
                        chk.reset();
                    }
                    buf = Some(chk);
                }
            }
            self.stat.probe_collision.fetch_add(1, Ordering::Relaxed);
            inner_entry = e.next;
        }
        *self.chk_buf.lock() = buf;
        Ok(None)
    }

    /// GetAllMatchedRows gets all the rows of the hash table that may match the probe row
    /// (the null-aware anti join's probe of a row with null keys).
    #[allow(clippy::too_many_arguments)]
    // go: hashRowContainer.GetAllMatchedRows L1
    pub fn get_all_matched_rows(
        &self,
        probe_h_ctx: &HashContext,
        probe_side_row: Row<'_>,
        probe_key_null_bits: Option<&ConcurrentBitmap>,
        mut matched: Vec<RowHandle>,
        need_check_build_col_pos: &mut Vec<usize>,
        need_check_probe_col_pos: &mut Vec<usize>,
        need_check_build_types: &mut Vec<FieldType>,
        need_check_probe_types: &mut Vec<FieldType>,
    ) -> Result<Vec<RowHandle>, Error> {
        let mut inner_ptrs: Vec<RowPtr> = Vec::new();
        self.hash_table.iter(&mut |_, e| {
            let mut entry_addr = e;
            while !entry_addr.is_nil() {
                let en = self.hash_table.entry(entry_addr);
                inner_ptrs.push(en.ptr);
                entry_addr = en.next;
            }
        });
        matched.clear();
        if inner_ptrs.is_empty() {
            return Ok(matched);
        }
        // all built bucket rows come from hash table, their bitmap are all nil (doesn't contain any null). so
        // we could only use the probe null bits to filter valid rows.
        let multi = probe_key_null_bits.is_some() && probe_h_ctx.na_key_col_idx.len() > 1;
        if let Some(bits) = probe_key_null_bits
            && probe_h_ctx.na_key_col_idx.len() > 1
        {
            // if len(probeHCtx.NaKeyColIdx)=1
            //     that means the NA-Join probe key is directly a (null) <-> (fetch all buckets), nothing to do.
            // else like
            //	   (null, 1, 2), we should use the not-null probe bit to filter rows. Only fetch rows like
            //     (  ? , 1, 2), that exactly with value as 1 and 2 in the second and third join key column.
            need_check_probe_col_pos.clear();
            need_check_build_col_pos.clear();
            need_check_build_types.clear();
            need_check_probe_types.clear();
            let key_col_len = self.h_ctx.na_key_col_idx.len();
            for i in 0..key_col_len {
                // since all bucket is from hash table (Not Null), so the buildSideNullBits check is eliminated.
                if bits.unsafe_is_set(i as isize) {
                    continue;
                }
                need_check_build_col_pos.push(self.h_ctx.na_key_col_idx[i]);
                need_check_build_types.push(self.h_ctx.all_types[i].clone());
                need_check_probe_col_pos.push(probe_h_ctx.na_key_col_idx[i]);
                need_check_probe_types.push(probe_h_ctx.all_types[i].clone());
            }
        }
        let mut buf = self.chk_buf.lock().take();
        if let Some(chk) = &mut buf {
            chk.reset();
        }
        let mut pending_disk: Vec<usize> = Vec::new();
        for ptr in inner_ptrs {
            if buf.as_ref().is_some_and(Chunk::is_full) {
                if pending_disk.is_empty() {
                    buf.as_mut().unwrap().reset();
                } else {
                    let full_chk = Arc::new(buf.take().unwrap());
                    for row_idx in pending_disk.drain(..) {
                        matched.push(RowHandle::new(Arc::clone(&full_chk), row_idx));
                    }
                }
            }
            match self
                .row_container
                .get_row_and_append_to_chunk_if_in_disk(ptr, buf.take())?
            {
                ContainerRow::InMemory { row, chk } => {
                    buf = chk;
                    if multi {
                        let ok = codec::equal_chunk_row(
                            &self.type_ctx,
                            row.row(),
                            need_check_build_types,
                            need_check_build_col_pos,
                            probe_side_row,
                            need_check_probe_types,
                            need_check_probe_col_pos,
                        )?;
                        if !ok {
                            continue;
                        }
                    }
                    matched.push(row);
                }
                ContainerRow::InDisk { row_idx, chk } => {
                    let ok = if multi {
                        codec::equal_chunk_row(
                            &self.type_ctx,
                            chk.get_row(row_idx),
                            need_check_build_types,
                            need_check_build_col_pos,
                            probe_side_row,
                            need_check_probe_types,
                            need_check_probe_col_pos,
                        )?
                    } else {
                        true
                    };
                    buf = Some(chk);
                    if ok {
                        pending_disk.push(row_idx);
                    }
                }
            }
        }
        if !pending_disk.is_empty()
            && let Some(last_chk) = buf.take()
        {
            let arc_chk = Arc::new(last_chk);
            for row_idx in pending_disk {
                matched.push(RowHandle::new(Arc::clone(&arc_chk), row_idx));
            }
        } else if let Some(chk) = buf.take() {
            *self.chk_buf.lock() = Some(chk);
        }
        Ok(matched)
    }

    /// GetNullBucketRows gets rows from `hash_na_null_bucket` whose non-null NA join key
    /// positions match `probe_side_row`.
    #[allow(clippy::too_many_arguments)]
    // go: hashRowContainer.GetNullBucketRows L1
    pub fn get_null_bucket_rows(
        &self,
        probe_h_ctx: &HashContext,
        probe_side_row: Row<'_>,
        probe_key_null_bits: Option<&ConcurrentBitmap>,
        mut matched: Vec<RowHandle>,
        need_check_build_col_pos: &mut Vec<usize>,
        need_check_probe_col_pos: &mut Vec<usize>,
        need_check_build_types: &mut Vec<FieldType>,
        need_check_probe_types: &mut Vec<FieldType>,
    ) -> Result<Vec<RowHandle>, Error> {
        matched.clear();
        let Some(bucket) = self.hash_na_null_bucket.as_ref() else {
            return Ok(matched);
        };
        let key_col_len = self.h_ctx.na_key_col_idx.len();
        let mut buf = self.chk_buf.lock().take();
        if let Some(chk) = &mut buf {
            chk.reset();
        }
        let mut pending_disk: Vec<usize> = Vec::new();
        for null_entry in &bucket.entries {
            if buf.as_ref().is_some_and(Chunk::is_full) {
                if pending_disk.is_empty() {
                    buf.as_mut().unwrap().reset();
                } else {
                    let full_chk = Arc::new(buf.take().unwrap());
                    for row_idx in pending_disk.drain(..) {
                        matched.push(RowHandle::new(Arc::clone(&full_chk), row_idx));
                    }
                }
            }
            let cr = self
                .row_container
                .get_row_and_append_to_chunk_if_in_disk(null_entry.ptr, buf.take())?;
            let (may_matched_in_mem, disk_row_idx) = match cr {
                ContainerRow::InMemory { row, chk } => {
                    buf = chk;
                    (Some(row), None)
                }
                ContainerRow::InDisk { row_idx, chk } => {
                    buf = Some(chk);
                    (None, Some(row_idx))
                }
            };
            let may_matched_row = match (&may_matched_in_mem, disk_row_idx) {
                (Some(r), _) => r.row(),
                (None, Some(ri)) => buf.as_ref().unwrap().get_row(ri),
                _ => unreachable!(),
            };
            // since null bucket is a unified bucket. cases like below:
            // case1: left side (probe side) has null
            //    left side key <1,null>, actually we can fetch all bucket <1, ?> and filter 1 at the first join key, once
            //    got a valid right row after other condition, then we can just return.
            // case2: left side (probe side) don't have null
            //    left side key <1, 2>, actually we should fetch <1,null>, <null, 2>, <null, null> from the null bucket because
            //    case like <3,null> is obviously not matched with the probe key.
            need_check_probe_col_pos.clear();
            need_check_build_col_pos.clear();
            need_check_build_types.clear();
            need_check_probe_types.clear();
            let ok = if let Some(bits) = probe_key_null_bits {
                // when probeKeyNullBits is not nil, check only positions that are non-null on both sides.
                for i in 0..key_col_len {
                    if bits.unsafe_is_set(i as isize)
                        || null_entry.null_bit_map.unsafe_is_set(i as isize)
                    {
                        continue;
                    }
                    need_check_build_col_pos.push(self.h_ctx.na_key_col_idx[i]);
                    need_check_build_types.push(self.h_ctx.all_types[i].clone());
                    need_check_probe_col_pos.push(probe_h_ctx.na_key_col_idx[i]);
                    need_check_probe_types.push(probe_h_ctx.all_types[i].clone());
                }
                codec::equal_chunk_row(
                    &self.type_ctx,
                    may_matched_row,
                    need_check_build_types,
                    need_check_build_col_pos,
                    probe_side_row,
                    need_check_probe_types,
                    need_check_probe_col_pos,
                )?
            } else {
                // when probeKeyNullBits is nil, check every position that is non-null on the build side.
                for i in 0..key_col_len {
                    if null_entry.null_bit_map.unsafe_is_set(i as isize) {
                        continue;
                    }
                    need_check_build_col_pos.push(self.h_ctx.na_key_col_idx[i]);
                    need_check_build_types.push(self.h_ctx.all_types[i].clone());
                    need_check_probe_col_pos.push(probe_h_ctx.na_key_col_idx[i]);
                    need_check_probe_types.push(probe_h_ctx.all_types[i].clone());
                }
                codec::equal_chunk_row(
                    &self.type_ctx,
                    may_matched_row,
                    need_check_build_types,
                    need_check_build_col_pos,
                    probe_side_row,
                    need_check_probe_types,
                    need_check_probe_col_pos,
                )?
            };
            if !ok {
                continue;
            }
            // once ok. just append the (maybe) valid build row for later other conditions check if any.
            if let Some(r) = may_matched_in_mem {
                matched.push(r);
            } else if let Some(ri) = disk_row_idx {
                pending_disk.push(ri);
            }
        }
        if !pending_disk.is_empty()
            && let Some(last_chk) = buf.take()
        {
            let arc_chk = Arc::new(last_chk);
            for row_idx in pending_disk {
                matched.push(RowHandle::new(Arc::clone(&arc_chk), row_idx));
            }
        } else if let Some(chk) = buf.take() {
            *self.chk_buf.lock() = Some(chk);
        }
        Ok(matched)
    }

    /// GetMatchedRowsAndPtrs get matched rows and Ptrs from probeRow. It can be called
    /// in multiple goroutines while each goroutine should keep its own
    /// h and buf.
    ///
    /// Go's deferred `Consume`s run on every return; an error of a `Consume` (Go panics
    /// with it) is returned after them. When `row_container` is spilled, disk-restored rows
    /// are batched into `chk_buf` chunks with `chk_buf_size_for_one_probe` memory accounting.
    // go: hashRowContainer.GetMatchedRowsAndPtrs L2 (batches spilled disk rows in chk_buf with per-probe mem accounting; deferred Consumes run before returning [M-DEFER])
    pub fn get_matched_rows_and_ptrs(
        &self,
        probe_key: u64,
        probe_row: Row<'_>,
        h_ctx: &HashContext,
        mut matched: Vec<RowHandle>,
        mut matched_ptrs: Vec<RowPtr>,
        need_ptr: bool,
    ) -> Result<(Vec<RowHandle>, Vec<RowPtr>), Error> {
        let mut entry = self.hash_table.get(probe_key);
        let mut inner_ptrs: Vec<RowPtr> = Vec::new();
        while !entry.is_nil() {
            let e = self.hash_table.entry(entry);
            inner_ptrs.push(e.ptr);
            entry = e.next;
        }
        if inner_ptrs.is_empty() {
            matched.clear();
            matched_ptrs.clear();
            return Ok((matched, matched_ptrs));
        }
        matched.clear();
        matched_ptrs.clear();

        let mut matched_data_size =
            matched.capacity() as i64 * rowSize + matched_ptrs.capacity() as i64 * rowPtrSize;
        let need_track_mem_usage = inner_ptrs.capacity() > signalCheckpointForJoinMask;
        let mut mem_delta: i64 = 0;
        let inner_ptrs_size = inner_ptrs.capacity() as i64 * rowPtrSize;
        let mut buf = self.chk_buf.lock().take();
        if let Some(chk) = &mut buf {
            chk.reset();
        }
        let mut pending_disk: Vec<(usize, Option<RowPtr>)> = Vec::new();

        let r = (|| {
            let prev_buf_size = self.chk_buf_size_for_one_probe.swap(0, Ordering::Relaxed);
            if prev_buf_size != 0 {
                self.mem_tracker.consume(-prev_buf_size)?;
            }
            if need_track_mem_usage {
                self.mem_tracker.consume(inner_ptrs_size)?;
            }

            for (i, &ptr) in inner_ptrs.iter().enumerate() {
                if buf.as_ref().is_some_and(Chunk::is_full) {
                    if pending_disk.is_empty() {
                        // Every row read into `buf` failed `match_join_key`: reset and reuse `buf`
                        // in place without wrapping or charging phantom memory.
                        buf.as_mut().unwrap().reset();
                    } else {
                        let full_chk = Arc::new(buf.take().unwrap());
                        let last_chunk_size = full_chk.memory_usage();
                        self.chk_buf_size_for_one_probe
                            .fetch_add(last_chunk_size, Ordering::Relaxed);
                        mem_delta += last_chunk_size;
                        for (row_idx, opt_ptr) in pending_disk.drain(..) {
                            matched.push(RowHandle::new(Arc::clone(&full_chk), row_idx));
                            if let Some(p) = opt_ptr {
                                matched_ptrs.push(p);
                            }
                        }
                    }
                }

                match self
                    .row_container
                    .get_row_and_append_to_chunk_if_in_disk(ptr, buf.take())?
                {
                    ContainerRow::InMemory { row, chk } => {
                        buf = chk;
                        let ok = self.match_join_key(row.row(), probe_row, h_ctx)?;
                        if ok {
                            matched.push(row);
                            if need_ptr {
                                matched_ptrs.push(ptr);
                            }
                        } else {
                            self.stat.probe_collision.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    ContainerRow::InDisk { row_idx, chk } => {
                        let ok = self.match_join_key(chk.get_row(row_idx), probe_row, h_ctx)?;
                        buf = Some(chk);
                        if ok {
                            pending_disk.push((row_idx, need_ptr.then_some(ptr)));
                        } else {
                            self.stat.probe_collision.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }

                if need_track_mem_usage
                    && (i & signalCheckpointForJoinMask == signalCheckpointForJoinMask)
                {
                    // Trigger Consume for checking the OOM Action signal
                    mem_delta += matched.capacity() as i64 * rowSize
                        + matched_ptrs.capacity() as i64 * rowPtrSize
                        - matched_data_size;
                    matched_data_size = matched.capacity() as i64 * rowSize
                        + matched_ptrs.capacity() as i64 * rowPtrSize;
                    self.mem_tracker.consume(mem_delta + 1)?;
                    mem_delta = 0;
                }
            }

            if !pending_disk.is_empty()
                && let Some(last_chk) = buf.take()
            {
                let arc_chk = Arc::new(last_chk);
                let last_chunk_size = arc_chk.memory_usage();
                self.chk_buf_size_for_one_probe
                    .fetch_add(last_chunk_size, Ordering::Relaxed);
                mem_delta += last_chunk_size;
                for (row_idx, opt_ptr) in pending_disk.drain(..) {
                    matched.push(RowHandle::new(Arc::clone(&arc_chk), row_idx));
                    if let Some(p) = opt_ptr {
                        matched_ptrs.push(p);
                    }
                }
            } else if let Some(chk) = buf.take() {
                *self.chk_buf.lock() = Some(chk);
            }
            Ok::<(), Error>(())
        })();
        if let Some(chk) = buf {
            *self.chk_buf.lock() = Some(chk);
        }
        // The deferred Consumes, last registered first.
        let mut first_err = r.err();
        if need_track_mem_usage && let Err(e) = self.mem_tracker.consume(-inner_ptrs_size) {
            first_err.get_or_insert(e);
        }
        if let Err(e) = self.mem_tracker.consume(mem_delta) {
            first_err.get_or_insert(e);
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok((matched, matched_ptrs)),
        }
    }

    // go: hashRowContainer.matchJoinKey L1
    fn match_join_key(
        &self,
        build_row: Row<'_>,
        probe_row: Row<'_>,
        probe_h_ctx: &HashContext,
    ) -> Result<bool, Error> {
        if !self.h_ctx.na_key_col_idx.is_empty() {
            return codec::equal_chunk_row(
                &self.type_ctx,
                build_row,
                &self.h_ctx.all_types,
                &self.h_ctx.na_key_col_idx,
                probe_row,
                &probe_h_ctx.all_types,
                &probe_h_ctx.na_key_col_idx,
            );
        }
        codec::equal_chunk_row(
            &self.type_ctx,
            build_row,
            &self.h_ctx.all_types,
            &self.h_ctx.key_col_idx,
            probe_row,
            &probe_h_ctx.all_types,
            &probe_h_ctx.key_col_idx,
        )
    }

    /// PutChunk puts a chunk into hashRowContainer and build hash map. It's not thread-safe.
    /// key of hash table: hash value of key columns
    /// value of hash table: RowPtr of the corresponded row
    // go: hashRowContainer.PutChunk L1
    pub fn put_chunk(&mut self, chk: Chunk, ignore_nulls: &[bool]) -> Result<(), Error> {
        self.put_chunk_selected(chk, None, ignore_nulls)
    }

    /// PutChunkSelected selectively puts a chunk into hashRowContainer and build hash map. It's not thread-safe.
    /// key of hash table: hash value of key columns
    /// value of hash table: RowPtr of the corresponded row
    ///
    /// Go hashes the chunk after adding it to the row container (the container keeps the
    /// pointer); here the container takes the chunk, so it is hashed from the container.
    /// Go's `Consume(GetAndCleanMemoryDelta())` is the A1 checkpoint (module doc).
    // go: hashRowContainer.PutChunkSelected L2 (the chunk is read back from the container; the memory delta becomes the A1 checkpoint [M-MEM, M-DEFER])
    pub fn put_chunk_selected(
        &mut self,
        chk: Chunk,
        selected: Option<&[bool]>,
        ignore_nulls: &[bool],
    ) -> Result<(), Error> {
        let start = Instant::now();
        let r = self.put_chunk_selected_inner(chk, selected, ignore_nulls);
        self.stat
            .build_table_elapse
            .fetch_add(start.elapsed().as_nanos() as i64, Ordering::Relaxed);
        r
    }

    /// Async variant of [`Self::put_chunk`] offloading `RowContainer` disk writes to `BlockingPool`
    /// (`D01.10` SP8).
    // glue: D01.10 SP8 async PutChunk offloading RowContainer spill to BlockingPool
    pub async fn put_chunk_async(
        &mut self,
        chk: Chunk,
        ignore_nulls: &[bool],
        pool: Option<&BlockingPool>,
    ) -> Result<(), Error> {
        self.put_chunk_selected_async(chk, None, ignore_nulls, pool)
            .await
    }

    /// Async variant of [`Self::put_chunk_selected`]: hashes `chk` in memory before moving it
    /// into `row_container.add_async(...)` so spilled builds never read chunks back from disk,
    /// and drains write-phase spill via `spill_if_needed`.
    // glue: D01.10 SP8 async PutChunkSelected offloading RowContainer spill to BlockingPool
    pub async fn put_chunk_selected_async(
        &mut self,
        chk: Chunk,
        selected: Option<&[bool]>,
        ignore_nulls: &[bool],
        pool: Option<&BlockingPool>,
    ) -> Result<(), Error> {
        let start = Instant::now();
        let r = self
            .put_chunk_selected_async_inner(chk, selected, ignore_nulls, pool)
            .await;
        self.stat
            .build_table_elapse
            .fetch_add(start.elapsed().as_nanos() as i64, Ordering::Relaxed);
        r
    }

    // glue: shared key hashing on &Chunk prior to RowContainer::add / add_async (avoids disk read-back when spilled)
    fn hash_build_chunk(
        &mut self,
        chk: &Chunk,
        selected: Option<&[bool]>,
        ignore_nulls: &[bool],
    ) -> Result<(usize, bool, Vec<bool>), Error> {
        let num_rows = chk.num_rows();
        self.h_ctx.init_hash(num_rows);

        let h_ctx = &mut self.h_ctx;
        for key_idx in 0..h_ctx.key_col_idx.len() {
            let col_idx = h_ctx.key_col_idx[key_idx];
            let ignore_null = ignore_nulls.len() > key_idx && ignore_nulls[key_idx];
            codec::hash_chunk_selected(
                &self.type_ctx,
                &mut h_ctx.hash_vals,
                chk,
                &h_ctx.all_types[key_idx],
                col_idx,
                &mut h_ctx.buf,
                &mut h_ctx.has_null,
                selected,
                ignore_null,
            )?;
        }
        let is_naaj = !h_ctx.na_key_col_idx.is_empty();
        let mut has_null_mark = vec![false; h_ctx.has_null.len()];
        for key_idx in 0..h_ctx.na_key_col_idx.len() {
            let col_idx = h_ctx.na_key_col_idx[key_idx];
            // NAAJ won't ignore any null values, but collect them up to probe.
            codec::hash_chunk_selected(
                &self.type_ctx,
                &mut h_ctx.hash_vals,
                chk,
                &h_ctx.all_types[key_idx],
                col_idx,
                &mut h_ctx.buf,
                &mut h_ctx.has_null,
                selected,
                false,
            )?;
            // after fetch one NA column, collect the null value to null bitmap for every row. (use hasNull flag to accelerate)
            // eg: if a NA Join cols is (a, b, c), for every build row here we maintained a 3-bit map to mark which column is null for them.
            for (row_idx, has_null) in h_ctx.has_null.iter_mut().enumerate().take(num_rows) {
                if *has_null {
                    h_ctx.na_col_null_bit_map[row_idx].unsafe_set(key_idx as isize);
                    // clean and try fetch next NA join col.
                    *has_null = false;
                    has_null_mark[row_idx] = true;
                }
            }
        }
        Ok((num_rows, is_naaj, has_null_mark))
    }

    // glue: shared hash-table insertion + A1 checkpoint after RowContainer::add / add_async
    fn insert_hashed_rows(
        &mut self,
        chk_idx: u32,
        num_rows: usize,
        is_naaj: bool,
        has_null_mark: &[bool],
        selected: Option<&[bool]>,
    ) -> Result<(), Error> {
        let h_ctx = &self.h_ctx;
        let hash_table = Arc::get_mut(&mut self.hash_table).ok_or_else(|| {
            Error::plain("internal error: the hash table written after ShallowCopy")
        })?;
        for i in 0..num_rows {
            if is_naaj {
                if let Some(selected) = selected
                    && !selected[i]
                {
                    continue;
                }
                if has_null_mark[i] {
                    // collect the null rows to slice.
                    let row_ptr = RowPtr {
                        chk_idx,
                        row_idx: i as u32,
                    };
                    // do not directly ref the null bits map here, because the bit map will be reset and reused in next batch of chunk data.
                    let bucket = self
                        .hash_na_null_bucket
                        .get_or_insert_with(|| Arc::new(HashNaNullBucket::default()));
                    let bucket = Arc::get_mut(bucket).ok_or_else(|| {
                        Error::plain(
                            "internal error: the hash NA null bucket written after ShallowCopy",
                        )
                    })?;
                    bucket.entries.push(NaEntry {
                        ptr: row_ptr,
                        null_bit_map: h_ctx.na_col_null_bit_map[i].clone_bitmap(),
                    });
                } else {
                    // insert the not-null rows to hash table.
                    let key = h_ctx.hash_vals[i].sum64();
                    let row_ptr = RowPtr {
                        chk_idx,
                        row_idx: i as u32,
                    };
                    hash_table.put(key, row_ptr);
                }
            } else {
                if selected.is_some_and(|s| !s[i]) || h_ctx.has_null[i] {
                    continue;
                }
                let key = h_ctx.hash_vals[i].sum64();
                let row_ptr = RowPtr {
                    chk_idx,
                    row_idx: i as u32,
                };
                hash_table.put(key, row_ptr);
            }
        }
        // Go: c.GetMemTracker().Consume(c.hashTable.GetAndCleanMemoryDelta()). The delta is
        // Go's estimate; the real bytes are in the TrackedAlloc (A1).
        let _ = hash_table.get_and_clean_memory_delta();
        self.alloc.flush();
        self.get_mem_tracker().checkpoint()?;
        Ok(())
    }

    // glue: async body of put_chunk_selected_async
    async fn put_chunk_selected_async_inner(
        &mut self,
        chk: Chunk,
        selected: Option<&[bool]>,
        ignore_nulls: &[bool],
        pool: Option<&BlockingPool>,
    ) -> Result<(), Error> {
        let chk_idx = self.row_container.num_chunks() as u32;
        let (num_rows, is_naaj, has_null_mark) =
            self.hash_build_chunk(&chk, selected, ignore_nulls)?;
        self.row_container.add_async(chk, pool).await?;
        self.insert_hashed_rows(chk_idx, num_rows, is_naaj, &has_null_mark, selected)?;
        self.row_container.spill_if_needed(pool).await
    }

    // glue: the body of PutChunkSelected under its deferred timer (M-DEFER)
    fn put_chunk_selected_inner(
        &mut self,
        chk: Chunk,
        selected: Option<&[bool]>,
        ignore_nulls: &[bool],
    ) -> Result<(), Error> {
        let chk_idx = self.row_container.num_chunks() as u32;
        let (num_rows, is_naaj, has_null_mark) =
            self.hash_build_chunk(&chk, selected, ignore_nulls)?;
        self.row_container.add(chk)?;
        self.insert_hashed_rows(chk_idx, num_rows, is_naaj, &has_null_mark, selected)
    }

    /// NumChunks returns the number of chunks in the rowContainer
    // go: hashRowContainer.NumChunks L1
    pub fn num_chunks(&self) -> usize {
        self.row_container.num_chunks()
    }

    /// NumRowsOfChunk returns the number of rows of a chunk
    // go: hashRowContainer.NumRowsOfChunk L1
    pub fn num_rows_of_chunk(&self, chk_id: usize) -> usize {
        self.row_container.num_rows_of_chunk(chk_id)
    }

    /// GetChunk returns chkIdx th chunk as an owned `Arc<Chunk>`.
    // go: hashRowContainer.GetChunk L1
    pub fn get_chunk(&self, chk_idx: usize) -> Result<Arc<Chunk>, Error> {
        self.row_container.get_chunk(chk_idx)
    }

    /// GetRow returns the row the ptr pointed to in the rowContainer.
    // go: hashRowContainer.GetRow L1
    pub fn get_row(&self, ptr: RowPtr) -> Result<RowHandle, Error> {
        self.row_container.get_row(ptr)
    }

    /// Len returns number of records in the hash table.
    // go: hashRowContainer.Len L1
    pub fn len(&self) -> u64 {
        self.hash_table.len()
    }

    // glue: Rust is_empty convention
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    // go: hashRowContainer.Close L2 (failpoint issue60926 not ported [M-DEFER])
    pub fn close(&mut self) -> Result<(), Error> {
        *self.chk_buf.lock() = None;
        let prev = self.chk_buf_size_for_one_probe.swap(0, Ordering::Relaxed);
        if prev != 0 {
            let _ = self.mem_tracker.consume(-prev);
        }
        let r = self.row_container.close();
        let d = self.mem_tracker.detach();
        r.and(d)
    }

    /// Async close waiting for any in-flight `ReadOnly` background spill to finish cleanly
    /// (`D01.10` SP8).
    // glue: D01.10 SP8 async Close draining background spill task
    pub async fn close_async(&mut self) -> Result<(), Error> {
        *self.chk_buf.lock() = None;
        let prev = self.chk_buf_size_for_one_probe.swap(0, Ordering::Relaxed);
        if prev != 0 {
            let _ = self.mem_tracker.consume(-prev);
        }
        let r = self.row_container.close_async().await;
        let d = self.mem_tracker.detach();
        r.and(d)
    }

    /// ActionSpill returns a SpillDiskAction for spilling over to disk.
    // go: hashRowContainer.ActionSpill L1
    pub fn action_spill(&self) -> Arc<SpillDiskAction> {
        self.row_container.action_spill()
    }

    /// AlreadySpilledSafeForTest indicates that records have spilled out into disk.
    // go: hashRowContainer.AlreadySpilledSafeForTest L1
    pub fn already_spilled_safe_for_test(&self) -> bool {
        self.row_container.already_spilled_safe_for_test()
    }

    /// Reports whether the build-side `RowContainer` has already spilled to disk (production
    /// alias for [`Self::already_spilled_safe_for_test`]).
    // glue: production-named spilled check for probe offload dispatch
    pub fn is_spilled(&self) -> bool {
        self.row_container.already_spilled_safe_for_test()
    }

    /// Drains any pending write-phase spill onto `BlockingPool` (`D01.10` SP8).
    // glue: D01.10 SP8 write-phase async spill checkpoint
    pub async fn spill_if_needed(&mut self, pool: Option<&BlockingPool>) -> Result<(), Error> {
        self.row_container.spill_if_needed(pool).await
    }

    /// Transitions the build-side `RowContainer` to `ReadOnly` so probe-phase / parent memory
    /// pressure can spill it in the background via `BlockingPool::try_spawn_blocking` (`D01.10` SP8).
    // glue: D01.10 SP8 transition build-side RowContainer to ReadOnly
    pub fn mark_read_only(&self, blocking_pool: Option<(BlockingPool, tokio::runtime::Handle)>) {
        self.row_container.mark_read_only(blocking_pool);
    }

    /// GetMemTracker returns the underlying memory usage tracker in hashRowContainer.
    // go: hashRowContainer.GetMemTracker L1
    pub fn get_mem_tracker(&self) -> &Arc<Tracker> {
        &self.mem_tracker
    }

    /// GetDiskTracker returns the underlying disk usage tracker in hashRowContainer.
    // go: hashRowContainer.GetDiskTracker L1
    pub fn get_disk_tracker(&self) -> &Arc<Tracker> {
        self.row_container.get_disk_tracker()
    }
}

impl Drop for HashRowContainer {
    // glue: release worker-local chk_buf_size_for_one_probe accounting when a shallow copy drops
    fn drop(&mut self) {
        let prev = self.chk_buf_size_for_one_probe.swap(0, Ordering::Relaxed);
        if prev != 0 {
            let _ = self.mem_tracker.consume(-prev);
        }
    }
}

const initialEntrySliceLen: usize = 64;
const maxEntrySliceLen: usize = 8192;

/// `unsafe.Sizeof(entry{})`: a `RowPtr` and a pointer.
const entrySize: i64 = 16;

/// `*entry`: the index of an entry in its `entryStore` (module doc).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EntryRef(u64);

impl EntryRef {
    /// `nil`.
    pub const NIL: EntryRef = EntryRef(u64::MAX);

    // glue: *entry == nil
    pub fn is_nil(self) -> bool {
        self == EntryRef::NIL
    }

    // glue: &es.slices[slice][pos]
    fn new(slice: usize, pos: usize) -> EntryRef {
        EntryRef(((slice as u64) << 32) | pos as u64)
    }

    // glue: &es.slices[slice][pos]
    fn parts(self) -> (usize, usize) {
        ((self.0 >> 32) as usize, (self.0 & 0xffff_ffff) as usize)
    }
}

/// A Go pointer, for the map accounting.
impl GoLayout for EntryRef {
    const GO_SIZE: u64 = 8;
    const GO_ALIGN: u64 = 8;
}

#[derive(Clone, Copy, Debug)]
pub struct Entry {
    pub ptr: RowPtr,
    pub next: EntryRef,
}

#[derive(Debug)]
pub struct NaEntry {
    pub ptr: RowPtr,
    pub null_bit_map: ConcurrentBitmap,
}

/// entryStore is used to store entry object
#[derive(Debug)]
pub struct EntryStore {
    slices: Vec<AVec<Entry, TrackedAlloc>>,
    cursor: usize,
}

/// The slices are allocated in `alloc` (A1); Go makes them with their full length, here
/// with their capacity and filled as `cursor` advances (L2).
// go: newEntryStore L2 (slices in a TrackedAlloc, filled as the cursor advances)
pub(crate) fn new_entry_store(alloc: &TrackedAlloc) -> EntryStore {
    EntryStore {
        slices: vec![AVec::with_capacity_in(initialEntrySliceLen, alloc.clone())],
        cursor: 0,
    }
}

impl EntryStore {
    // go: entryStore.GetStore L2 (returns a reference to a nil entry, module doc)
    pub(crate) fn get_store(&mut self) -> (EntryRef, i64) {
        let mut mem_delta = 0;
        let mut slice_idx = self.slices.len() - 1;
        let cap = self.slices[slice_idx].capacity();
        if self.cursor >= cap {
            let mut size = cap * 2;
            if size >= maxEntrySliceLen {
                size = maxEntrySliceLen;
            }
            let alloc = self.slices[slice_idx].allocator().clone();
            self.slices.push(AVec::with_capacity_in(size, alloc));
            slice_idx += 1;
            self.cursor = 0;
            mem_delta = entrySize * size as i64;
        }
        self.slices[slice_idx].push(Entry {
            ptr: RowPtr::default(),
            next: EntryRef::NIL,
        });
        let e = EntryRef::new(slice_idx, self.cursor);
        self.cursor += 1;
        (e, mem_delta)
    }

    // glue: *entry
    pub(crate) fn entry(&self, e: EntryRef) -> Entry {
        let (s, p) = e.parts();
        self.slices[s][p]
    }

    // glue: *entry (for writing)
    pub(crate) fn entry_mut(&mut self, e: EntryRef) -> &mut Entry {
        let (s, p) = e.parts();
        &mut self.slices[s][p]
    }
}

/// BaseHashTable is the interface of the hash table used in hash join
#[allow(clippy::len_without_is_empty)] // Go's interface has Len only
pub trait BaseHashTable: std::fmt::Debug + Send + Sync {
    // glue: Go interface method
    fn put(&mut self, hash_key: u64, row_ptr: RowPtr);
    /// e := Get(hashKey)
    /// for ; e != nil; e = e.next {
    ///    rowPtr := e.ptr
    ///    ...
    /// }
    // glue: Go interface method
    fn get(&self, hash_key: u64) -> EntryRef;
    // glue: Go interface method
    fn len(&self) -> u64;
    /// GetAndCleanMemoryDelta gets and cleans the memDelta of the BaseHashTable. Memory delta will be cleared after each fetch.
    /// It indicates the memory delta of the BaseHashTable since the last calling GetAndCleanMemoryDelta().
    // glue: Go interface method
    fn get_and_clean_memory_delta(&mut self) -> i64;
    // glue: Go interface method
    fn iter(&self, f: &mut dyn FnMut(u64, EntryRef));
    /// The entry a reference points to (`*entry`, module doc).
    // glue: *entry
    fn entry(&self, e: EntryRef) -> Entry;
}

/// unsafeHashTable stores the map of hashKey and RowPtr. Not thread-safe.
#[derive(Debug)]
pub struct UnsafeHashTable {
    entry_store: EntryStore,
    length: u64,
    hash_map: MemAwareMap<u64, EntryRef, TrackedAlloc>,
    /// the memory delta of the unsafeHashTable since the last calling GetAndCleanMemoryDelta()
    mem_delta: i64,
}

/// newUnsafeHashTable creates a new unsafeHashTable. estCount means the estimated size of the hashMap.
/// If unknown, set it to 0.
///
/// `hack.MemAwareMap.Init` only models maps made without a size hint (see `tidb_kv::hack`):
/// `estCount` is not passed to the map (L2). No caller in v8.5.8 production code.
// go: newUnsafeHashTable L2 (no size hint, see the comment; the table in a TrackedAlloc, A1)
pub fn new_unsafe_hash_table(_est_count: usize, alloc: &TrackedAlloc) -> UnsafeHashTable {
    UnsafeHashTable {
        hash_map: new_mem_aware_map_in(0, alloc.clone()),
        entry_store: new_entry_store(alloc),
        length: 0,
        mem_delta: 0,
    }
}

impl BaseHashTable for UnsafeHashTable {
    /// Put puts the key/rowPtr pairs to the unsafeHashTable, multiple rowPtrs are stored in a list.
    // go: unsafeHashTable.Put L1
    fn put(&mut self, hash_key: u64, row_ptr: RowPtr) {
        let old_entry = self
            .hash_map
            .m
            .get(&hash_key)
            .copied()
            .unwrap_or(EntryRef::NIL);
        let (new_entry, mut mem_delta) = self.entry_store.get_store();
        let e = self.entry_store.entry_mut(new_entry);
        e.ptr = row_ptr;
        e.next = old_entry;
        mem_delta += self.hash_map.set(hash_key, new_entry);
        self.length += 1;
        self.mem_delta += mem_delta;
    }

    /// Get gets the values of the "key" and appends them to "values".
    // go: unsafeHashTable.Get L1
    fn get(&self, hash_key: u64) -> EntryRef {
        self.hash_map
            .m
            .get(&hash_key)
            .copied()
            .unwrap_or(EntryRef::NIL)
    }

    /// Len returns the number of rowPtrs in the unsafeHashTable, the number of keys may be less than Len
    /// if the same key is put more than once.
    // go: unsafeHashTable.Len L1
    fn len(&self) -> u64 {
        self.length
    }

    /// GetAndCleanMemoryDelta gets and cleans the memDelta of the unsafeHashTable.
    // go: unsafeHashTable.GetAndCleanMemoryDelta L1
    fn get_and_clean_memory_delta(&mut self) -> i64 {
        let mem_delta = self.mem_delta;
        self.mem_delta = 0;
        mem_delta
    }

    // go: unsafeHashTable.Iter L1
    fn iter(&self, traverse: &mut dyn FnMut(u64, EntryRef)) {
        for (&k, &entry_addr) in self.hash_map.m.iter() {
            traverse(k, entry_addr);
        }
    }

    // glue: *entry
    fn entry(&self, e: EntryRef) -> Entry {
        self.entry_store.entry(e)
    }
}

/// concurrentMapHashTable is a concurrent hash table built on concurrentMap
#[derive(Debug)]
pub struct ConcurrentMapHashTable {
    hash_map: ConcurrentMap,
    entry_store: EntryStore,
    length: u64,
    /// the memory delta of the concurrentMapHashTable since the last calling GetAndCleanMemoryDelta()
    mem_delta: i64,
}

/// `unsafe.Sizeof(concurrentMapHashTable{})`: a slice, a pointer, two 64-bit integers.
const concurrentMapHashTableSize: i64 = 48;
/// `unsafe.Sizeof(concurrentMapShared{})`: `hack.MemAwareMap` (32) and `syncutil.RWMutex` (24).
const concurrentMapSharedSize: i64 = 56;
/// `unsafe.Sizeof(entryStore{})`: a slice and an int.
const entryStoreSize: i64 = 32;

/// NewConcurrentMapHashTable creates a concurrentMapHashTable
///
/// The table is allocated in `alloc` (A1); the memory delta is Go's estimate.
// go: NewConcurrentMapHashTable L2 (the table in a TrackedAlloc, A1)
pub fn new_concurrent_map_hash_table(alloc: &TrackedAlloc) -> ConcurrentMapHashTable {
    let hash_map = new_concurrent_map(alloc);
    let mut mem_delta =
        concurrentMapHashTableSize + hash_map.shards().len() as i64 * concurrentMapSharedSize;
    for m in hash_map.shards() {
        let m: &ConcurrentMapShared = m;
        mem_delta += m.items.bytes as i64;
    }
    mem_delta += entryStoreSize + entrySize * initialEntrySliceLen as i64;
    ConcurrentMapHashTable {
        hash_map,
        entry_store: new_entry_store(alloc),
        length: 0,
        mem_delta,
    }
}

impl BaseHashTable for ConcurrentMapHashTable {
    /// Len return the number of rowPtrs in the concurrentMapHashTable
    // go: concurrentMapHashTable.Len L1
    fn len(&self) -> u64 {
        self.length
    }

    /// Put puts the key/rowPtr pairs to the concurrentMapHashTable, multiple rowPtrs are stored in a list.
    ///
    /// The build owns the table (`&mut`), so Go's atomic adds are plain ones (concurrent_map.rs).
    // go: concurrentMapHashTable.Put L2 (plain adds on the owned table [M-LOCK])
    fn put(&mut self, hash_key: u64, row_ptr: RowPtr) {
        let (new_entry, mut mem_delta) = self.entry_store.get_store();
        let e = self.entry_store.entry_mut(new_entry);
        e.ptr = row_ptr;
        e.next = EntryRef::NIL;
        mem_delta += self
            .hash_map
            .insert(hash_key, new_entry, &mut self.entry_store);
        if mem_delta != 0 {
            self.mem_delta += mem_delta;
        }
        self.length += 1;
    }

    /// Get gets the values of the "key" and appends them to "values".
    // go: concurrentMapHashTable.Get L1
    fn get(&self, hash_key: u64) -> EntryRef {
        let (entry_addr, _) = self.hash_map.get(hash_key);
        entry_addr
    }

    /// Iter gets the every value of the hash table.
    // go: concurrentMapHashTable.Iter L1
    fn iter(&self, traverse: &mut dyn FnMut(u64, EntryRef)) {
        self.hash_map.iter_cb(traverse);
    }

    /// GetAndCleanMemoryDelta gets and cleans the memDelta of the concurrentMapHashTable. Memory delta will be cleared after each fetch.
    // go: concurrentMapHashTable.GetAndCleanMemoryDelta L1
    fn get_and_clean_memory_delta(&mut self) -> i64 {
        std::mem::take(&mut self.mem_delta)
    }

    // glue: *entry
    fn entry(&self, e: EntryRef) -> Entry {
        self.entry_store.entry(e)
    }
}
