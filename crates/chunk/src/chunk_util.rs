//! go-file: pkg/util/chunk/chunk_util.go
//!
//! Row copying helpers, `ColumnSwapHelper` (N5a 3.1: L1), and `#609 B2` [`SpillFile`]
//! (`diskFileReaderWriter`: checksum + optional AES-128-CTR encryption + 0600 RAII temp file +
//! `DiskTracker` accounting).

// Go index loops over `selected` (workspace style-lint list).
#![allow(clippy::needless_range_loop)]

use std::collections::HashMap;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::{Arc, OnceLock};

use tidb_base::Error;
use tidb_base::errors;
use tidb_memory::disk::Tracker as DiskTracker;

use crate::checksum::{self, ReadAt, WriteCloser};
use crate::chunk::Chunk;
use crate::chunk::col_mut;
use crate::chunk::msgErrSelNotNil;
use crate::column::Column;
use crate::encrypt;

/// CopySelectedJoinRowsDirect directly copies the selected joined rows from the source Chunk
/// to the destination Chunk.
/// Return true if at least one joined row was selected.
// go: CopySelectedJoinRowsDirect L1
pub fn copy_selected_join_rows_direct(
    src: &Chunk,
    selected: &[bool],
    dst: &mut Chunk,
) -> Result<bool, Error> {
    if src.num_rows() == 0 {
        return Ok(false);
    }
    if src.sel.is_some() || dst.sel.is_some() {
        return Err(errors::new(msgErrSelNotNil));
    }
    if src.cols().is_empty() {
        let num_selected = selected.iter().filter(|&&s| s).count();
        dst.num_virtual_rows += num_selected;
        return Ok(num_selected > 0);
    }

    let old_len = dst.cols()[0].length;
    for (j, src_col) in src.cols().iter().enumerate() {
        let dst_col = dst.column_mut(j);
        if src_col.is_fixed() {
            for (i, &sel) in selected.iter().enumerate() {
                if !sel {
                    continue;
                }
                dst_col.append_null_bitmap_inner(!src_col.is_null(i));
                dst_col.length += 1;

                let elem_len = src_col.elem_len();
                let offset = i * elem_len;
                dst_col
                    .data
                    .append(&src_col.data.capb()[offset..offset + elem_len]);
            }
        } else {
            for (i, &sel) in selected.iter().enumerate() {
                if !sel {
                    continue;
                }
                dst_col.append_null_bitmap_inner(!src_col.is_null(i));
                dst_col.length += 1;

                let (start, end) = (src_col.offsets.i64_at(i), src_col.offsets.i64_at(i + 1));
                dst_col
                    .data
                    .append(&src_col.data.capb()[start as usize..end as usize]);
                dst_col.offsets.push_i64(dst_col.data.len() as i64);
            }
        }
    }
    let num_selected = dst.cols()[0].length - old_len;
    dst.num_virtual_rows += num_selected;
    Ok(num_selected > 0)
}

/// CopySelectedJoinRowsWithSameOuterRows copies the selected joined rows from the source Chunk
/// to the destination Chunk.
/// Return true if at least one joined row was selected.
///
/// NOTE: All the outer rows in the source Chunk should be the same.
// go: CopySelectedJoinRowsWithSameOuterRows L1
#[allow(clippy::too_many_arguments)]
pub fn copy_selected_join_rows_with_same_outer_rows(
    src: &Chunk,
    inner_col_offset: usize,
    inner_col_len: usize,
    outer_col_offset: usize,
    outer_col_len: usize,
    selected: &[bool],
    dst: &mut Chunk,
) -> Result<bool, Error> {
    if src.num_rows() == 0 {
        return Ok(false);
    }
    if src.sel.is_some() || dst.sel.is_some() {
        return Err(errors::new(msgErrSelNotNil));
    }

    let num_selected =
        copy_selected_inner_rows(inner_col_offset, inner_col_len, src, selected, dst);
    copy_same_outer_rows(outer_col_offset, outer_col_len, src, num_selected, dst);
    dst.num_virtual_rows += num_selected;
    Ok(num_selected > 0)
}

/// CopySelectedRows copies the selected rows in srcCol to dstCol
// go: CopySelectedRows L1
pub fn copy_selected_rows(dst_col: &mut Column, src_col: &Column, selected: &[bool]) {
    copy_selected_rows_with_row_id_func(dst_col, src_col, selected, 0, selected.len(), |i| i);
}

/// CopySelectedRowsWithRowIDFunc copies the selected rows in srcCol to dstCol
// go: CopySelectedRowsWithRowIDFunc L1
pub fn copy_selected_rows_with_row_id_func(
    dst_col: &mut Column,
    src_col: &Column,
    selected: &[bool],
    start: usize,
    end: usize,
    row_id_func: impl Fn(usize) -> usize,
) {
    if src_col.is_fixed() {
        for i in start..end {
            if !selected[i] {
                continue;
            }
            let row_id = row_id_func(i);
            dst_col.append_null_bitmap_inner(!src_col.is_null(row_id));
            dst_col.length += 1;

            let elem_len = src_col.elem_len();
            let offset = row_id * elem_len;
            dst_col
                .data
                .append(&src_col.data.capb()[offset..offset + elem_len]);
        }
    } else {
        for i in start..end {
            if !selected[i] {
                continue;
            }
            let row_id = row_id_func(i);
            dst_col.append_null_bitmap_inner(!src_col.is_null(row_id));
            dst_col.length += 1;

            let (start, end) = (
                src_col.offsets.i64_at(row_id),
                src_col.offsets.i64_at(row_id + 1),
            );
            dst_col
                .data
                .append(&src_col.data.capb()[start as usize..end as usize]);
            dst_col.offsets.push_i64(dst_col.data.len() as i64);
        }
    }
}

/// copySelectedInnerRows copies the selected inner rows from the source Chunk
/// to the destination Chunk.
/// return the number of rows which is selected.
// go: copySelectedInnerRows L1
fn copy_selected_inner_rows(
    inner_col_offset: usize,
    inner_col_len: usize,
    src: &Chunk,
    selected: &[bool],
    dst: &mut Chunk,
) -> usize {
    let src_cols = &src.cols()[inner_col_offset..inner_col_offset + inner_col_len];
    if src_cols.is_empty() {
        return selected.iter().filter(|&&s| s).count();
    }
    let old_len = dst.cols()[inner_col_offset].length;
    for (j, src_col) in src_cols.iter().enumerate() {
        let dst_col = dst.column_mut(inner_col_offset + j);
        copy_selected_rows(dst_col, src_col, selected);
    }
    dst.cols()[inner_col_offset].length - old_len
}

/// copySameOuterRows copies the continuous 'numRows' outer rows in the source Chunk
/// to the destination Chunk.
// go: copySameOuterRows L1
fn copy_same_outer_rows(
    outer_col_offset: usize,
    outer_col_len: usize,
    src: &Chunk,
    num_rows: usize,
    dst: &mut Chunk,
) {
    if num_rows == 0 || outer_col_len == 0 {
        return;
    }
    let row = src.get_row(0);
    let src_cols = &src.cols()[outer_col_offset..outer_col_offset + outer_col_len];
    for (i, src_col) in src_cols.iter().enumerate() {
        let dst_col = col_mut(&mut dst.cols_mut()[outer_col_offset + i]);
        dst_col.append_multi_same_null_bitmap(!src_col.is_null(row.idx()), num_rows);
        dst_col.length += num_rows;
        if src_col.is_fixed() {
            let elem_len = src_col.elem_len();
            let start = row.idx() * elem_len;
            let end = start + num_rows * elem_len;
            dst_col.data.append(&src_col.data.capb()[start..end]);
        } else {
            let (start, end) = (
                src_col.offsets.i64_at(row.idx()),
                src_col.offsets.i64_at(row.idx() + num_rows),
            );
            dst_col
                .data
                .append(&src_col.data.capb()[start as usize..end as usize]);
            let elem_len =
                src_col.offsets.i64_at(row.idx() + 1) - src_col.offsets.i64_at(row.idx());
            for _ in 0..num_rows {
                let last = dst_col.offsets.last_i64();
                dst_col.offsets.push_i64(last + elem_len);
            }
        }
    }
}

/// ColumnSwapHelper is used to help swap columns in a chunk.
#[derive(Debug, Default)]
pub struct ColumnSwapHelper {
    /// InputIdxToOutputIdxes maps the input column index to the output column indexes.
    pub input_idx_to_output_idxes: HashMap<usize, Vec<usize>>,
    /// mergedInputIdxToOutputIdxes is only determined in runtime when saw the input chunk.
    /// Go: an atomic.Pointer set once with CompareAndSwap(nil, ...).
    merged_input_idx_to_output_idxes: OnceLock<Vec<(usize, Vec<usize>)>>,
}

impl ColumnSwapHelper {
    /// SwapColumns evaluates "Column" expressions.
    /// it will change the content of the input Chunk.
    ///
    /// Go ranges over a map (random order); the merged entries are visited in input index
    /// order here (mapping rule M-MAPORDER). Every order yields the same column sharing.
    // go: ColumnSwapHelper.SwapColumns L1 [M-MAPORDER]
    pub fn swap_columns(&self, input: &mut Chunk, output: &mut Chunk) -> Result<(), Error> {
        // mergedInputIdxToOutputIdxes only can be determined in runtime when we saw the input chunk structure.
        let merged = self.merged_input_idx_to_output_idxes.get_or_init(|| {
            self.merge_input_idx_to_output_idxes(input, &self.input_idx_to_output_idxes)
        });
        for (input_idx, output_idxes) in merged {
            output.swap_column(output_idxes[0], input, *input_idx)?;
            for &o in &output_idxes[1..] {
                output.make_ref(output_idxes[0], o);
            }
        }
        Ok(())
    }

    /// mergeInputIdxToOutputIdxes merges separate inputIdxToOutputIdxes entries when column references
    /// are detected within the input chunk. This process ensures consistent handling of columns derived
    /// from the same original source (see the Go comment for the full example: two output
    /// columns that reference the same input column must be swapped as one).
    ///
    /// Go groups the aliased input columns with a disjoint set whose root is the smallest
    /// index of the group (`Union(i, j)` with `i < j` keeps `i` as the root); the root is
    /// computed directly here. The output lists are concatenated in input index order (Go:
    /// map order, M-MAPORDER).
    // go: ColumnSwapHelper.mergeInputIdxToOutputIdxes L2 (disjointset inlined: the root is the smallest aliased index; M-MAPORDER: entries in input index order)
    fn merge_input_idx_to_output_idxes(
        &self,
        input: &Chunk,
        input_idx_to_output_idxes: &HashMap<usize, Vec<usize>>,
    ) -> Vec<(usize, Vec<usize>)> {
        let cols = input.cols();
        let root = |i: usize| -> usize {
            if i >= cols.len() {
                return i;
            }
            (0..i)
                .find(|&j| crate::ColArc::ptr_eq(&cols[j], &cols[i]))
                .unwrap_or(i)
        };
        let mut keys: Vec<usize> = input_idx_to_output_idxes.keys().copied().collect();
        keys.sort_unstable();
        let mut merged: Vec<(usize, Vec<usize>)> = Vec::new();
        for input_idx in keys {
            let original_val = root(input_idx);
            let outs = &input_idx_to_output_idxes[&input_idx];
            match merged.iter_mut().find(|(k, _)| *k == original_val) {
                Some((_, v)) => v.extend_from_slice(outs),
                None => merged.push((original_val, outs.clone())),
            }
        }
        merged.sort_by_key(|(k, _)| *k);
        merged
    }
}

/// NewColumnSwapHelper creates a new ColumnSwapHelper.
// go: NewColumnSwapHelper L1
pub fn new_column_swap_helper(used_column_index: &[usize]) -> ColumnSwapHelper {
    let mut helper = ColumnSwapHelper::default();
    for (output_index, &input_index) in used_column_index.iter().enumerate() {
        helper
            .input_idx_to_output_idxes
            .entry(input_index)
            .or_default()
            .push(output_index);
    }
    helper
}

/// Transparently serves unflushed tail bytes buffered in a writer cache after the underlying
/// [`ReadAt`] reaches EOF.
// glue: in-memory tail cache reader for SpillFile (Go row_in_disk.go ReaderWithCache; full row_in_disk markers in Part 3)
pub struct ReaderWithCache<'a, R: ReadAt> {
    r: R,
    cache_off: u64,
    cache: &'a [u8],
}

impl<'a, R: ReadAt> ReaderWithCache<'a, R> {
    // glue: constructor
    pub fn new(r: R, cache: &'a [u8], cache_off: i64) -> Self {
        Self {
            r,
            cache_off: u64::try_from(cache_off).unwrap_or(0),
            cache,
        }
    }
}

impl<R: ReadAt> ReadAt for ReaderWithCache<'_, R> {
    // glue: Go ReaderWithCache.ReadAt
    fn read_at(&self, p: &mut [u8], off: u64) -> io::Result<usize> {
        let mut read_cnt = self.r.read_at(p, off)?;
        if read_cnt == p.len() {
            return Ok(read_cnt);
        }
        let rem = &mut p[read_cnt..];
        let cur_off = off.saturating_add(read_cnt as u64);
        if cur_off < self.cache_off {
            return Ok(read_cnt);
        }
        let beg = usize::try_from(cur_off - self.cache_off).unwrap_or(usize::MAX);
        if beg >= self.cache.len() {
            return Ok(read_cnt);
        }
        let avail = (self.cache.len() - beg).min(rem.len());
        rem[..avail].copy_from_slice(&self.cache[beg..beg + avail]);
        read_cnt += avail;
        Ok(read_cnt)
    }
}

/// Go `io.SectionReader`: sequential `Read`/`Seek` and positional `ReadAt` view over `[base, limit)`.
pub struct SectionReader<R: ReadAt> {
    r: R,
    base: u64,
    off: u64,
    limit: u64,
}

impl<R: ReadAt> SectionReader<R> {
    // glue: Go io.NewSectionReader
    pub fn new(r: R, off: i64, n: i64) -> Self {
        let base = u64::try_from(off).unwrap_or(0);
        let len = u64::try_from(n).unwrap_or(0);
        let limit = base.saturating_add(len);
        Self {
            r,
            base,
            off: base,
            limit,
        }
    }

    // glue: Go (*io.SectionReader).Size
    pub fn size(&self) -> u64 {
        self.limit.saturating_sub(self.base)
    }
}

impl<R: ReadAt> Read for SectionReader<R> {
    // glue: Go (*io.SectionReader).Read
    fn read(&mut self, mut buf: &mut [u8]) -> io::Result<usize> {
        if self.off >= self.limit {
            return Ok(0);
        }
        let max = (self.limit - self.off) as usize;
        if buf.len() > max {
            buf = &mut buf[..max];
        }
        let n = self.r.read_at(buf, self.off)?;
        self.off += n as u64;
        Ok(n)
    }
}

impl<R: ReadAt> Seek for SectionReader<R> {
    // glue: Go (*io.SectionReader).Seek
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let target: i128 = match pos {
            SeekFrom::Start(s) => i128::from(self.base) + i128::from(s),
            SeekFrom::Current(d) => i128::from(self.off) + i128::from(d),
            SeekFrom::End(d) => i128::from(self.limit) + i128::from(d),
        };
        if target < i128::from(self.base) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "seek before section start",
            ));
        }
        self.off = u64::try_from(target).unwrap_or(u64::MAX);
        Ok(self.off - self.base)
    }
}

impl<R: ReadAt> ReadAt for SectionReader<R> {
    // glue: Go (*io.SectionReader).ReadAt
    fn read_at(&self, mut buf: &mut [u8], off: u64) -> io::Result<usize> {
        let abs = self.base.saturating_add(off);
        if abs >= self.limit {
            return Ok(0);
        }
        let max = (self.limit - abs) as usize;
        if buf.len() > max {
            buf = &mut buf[..max];
        }
        self.r.read_at(buf, abs)
    }
}

/// Thin `WriteCloser` wrapper around `Arc<File>` so `SpillFile` shares one OS file descriptor
/// between its writer stack and concurrent `ReadAt` readers without duplicating fds.
struct ArcFileWriter(Arc<File>);

impl Write for ArcFileWriter {
    // glue: forward Write to &File
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        (&*self.0).write(buf)
    }

    // glue: forward flush to &File
    fn flush(&mut self) -> io::Result<()> {
        (&*self.0).flush()
    }
}

impl WriteCloser for ArcFileWriter {
    // glue: fd closes when all Arc<File> references drop
    fn close(&mut self) -> io::Result<()> {
        self.flush()
    }
}

enum SpillUnderlying {
    Plain(ArcFileWriter),
    Encrypted(Box<encrypt::Writer<ArcFileWriter>>),
}

impl Write for SpillUnderlying {
    // glue: dispatch Write to plain or encrypted layer
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            SpillUnderlying::Plain(w) => w.write(buf),
            SpillUnderlying::Encrypted(w) => w.write(buf),
        }
    }

    // glue: dispatch flush
    fn flush(&mut self) -> io::Result<()> {
        match self {
            SpillUnderlying::Plain(w) => w.flush(),
            SpillUnderlying::Encrypted(w) => w.flush(),
        }
    }
}

impl WriteCloser for SpillUnderlying {
    // glue: dispatch close
    fn close(&mut self) -> io::Result<()> {
        match self {
            SpillUnderlying::Plain(w) => w.close(),
            SpillUnderlying::Encrypted(w) => w.close(),
        }
    }
}

/// Zero-allocation random-access reader over a [`SpillFile`], transparently combining on-disk
/// decryption, CRC-32 verification, and unflushed writer tail caches.
pub enum SpillReader<'a> {
    Plain(ReaderWithCache<'a, checksum::Reader<&'a File>>),
    Encrypted(
        ReaderWithCache<'a, checksum::Reader<ReaderWithCache<'a, encrypt::Reader<&'a File>>>>,
    ),
}

impl ReadAt for SpillReader<'_> {
    // glue: dispatch ReadAt for SpillReader
    fn read_at(&self, buf: &mut [u8], off: u64) -> io::Result<usize> {
        match self {
            SpillReader::Plain(r) => r.read_at(buf, off),
            SpillReader::Encrypted(r) => r.read_at(buf, off),
        }
    }
}

/// `#609 B2` spill file encapsulation (`pkg/util/chunk/chunk_util.go` `diskFileReaderWriter`):
/// bundles a mode-`0600` RAII temporary file, 1024B CRC-32 checksum framing, optional AES-128-CTR
/// encryption, `DiskTracker` quota accounting, and a single authoritative `off_write` logical
/// byte counter updated exclusively inside `std::io::Write::write`.
pub struct SpillFile {
    // Field drop order matters: writer and file drop BEFORE temp_path so the OS fd is closed
    // prior to unlinking the file.
    checksum_writer: Option<checksum::Writer<SpillUnderlying>>,
    file: Option<Arc<File>>,
    temp_path: Option<tempfile::TempPath>,
    ctr_cipher: Option<encrypt::CtrCipher>,
    off_write: i64,
    disk_tracker: Option<Arc<DiskTracker>>,
    tracked_bytes: i64,
    quota_err: Option<Error>,
    finalized: bool,
}

impl SpillFile {
    /// Creates a new spill file in the configured `TempStoragePath` with optional encryption per
    /// `security.spilled_file_encryption_method`.
    // go: diskFileReaderWriter.initWithFileName L2 (#609 B2 SpillFile with tempfile 0600 + RAII Drop + DiskTracker)
    pub fn init_with_file_name(
        file_name: &str,
        disk_tracker: Option<Arc<DiskTracker>>,
    ) -> Result<Self, Error> {
        let cfg = tidb_base::config::get_global_config();
        let dir = Path::new(&cfg.temp_storage_path).to_path_buf();
        let encrypt = cfg.security.spilled_file_encryption_method
            != tidb_base::config::SpilledFileEncryptionMethodPlaintext;
        Self::create_in(&dir, file_name, encrypt, disk_tracker)
    }

    /// Creates a new spill file in `dir` with explicit encryption toggle (used by `init_with_file_name`
    /// and isolated unit tests).
    // glue: parameterized SpillFile constructor
    pub fn create_in(
        dir: &Path,
        prefix: &str,
        encrypt: bool,
        disk_tracker: Option<Arc<DiskTracker>>,
    ) -> Result<Self, Error> {
        let mut builder = tempfile::Builder::new();
        builder.prefix(prefix);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            builder.permissions(std::fs::Permissions::from_mode(0o600));
        }
        let named = builder
            .tempfile_in(dir)
            .map_err(|e| Error::plain(e.to_string()))?;
        let (std_file, temp_path) = named.into_parts();
        let file = Arc::new(std_file);

        let (underlying, ctr_cipher) = if encrypt {
            let ctr = encrypt::new_ctr_cipher().map_err(|e| Error::plain(e.to_string()))?;
            let cipher_writer = encrypt::new_writer(ArcFileWriter(Arc::clone(&file)), ctr.clone());
            (
                SpillUnderlying::Encrypted(Box::new(cipher_writer)),
                Some(ctr),
            )
        } else {
            (
                SpillUnderlying::Plain(ArcFileWriter(Arc::clone(&file))),
                None,
            )
        };
        let checksum_writer = checksum::new_writer(underlying);

        Ok(Self {
            checksum_writer: Some(checksum_writer),
            file: Some(file),
            temp_path: Some(temp_path),
            ctr_cipher,
            off_write: 0,
            disk_tracker,
            tracked_bytes: 0,
            quota_err: None,
            finalized: false,
        })
    }

    /// Returns a random-access reader covering both flushed on-disk blocks and unflushed tail
    /// caches.
    // go: diskFileReaderWriter.getReader L2 (#609 B2 SpillReader enum borrowing SpillFile caches)
    pub fn get_reader(&self) -> Result<SpillReader<'_>, Error> {
        let file = self
            .file
            .as_deref()
            .ok_or_else(|| Error::plain("spill file is closed"))?;
        let csw = self
            .checksum_writer
            .as_ref()
            .ok_or_else(|| Error::plain("spill file is closed"))?;
        let cs_cache = csw.get_cache();
        let cs_off = csw.get_cache_data_offset();

        match (csw.inner(), &self.ctr_cipher) {
            (SpillUnderlying::Encrypted(cw), Some(ctr)) => {
                let enc_reader = encrypt::new_reader(file, ctr.clone());
                let enc_cached =
                    ReaderWithCache::new(enc_reader, cw.get_cache(), cw.get_cache_data_offset());
                let cs_reader = checksum::new_reader(enc_cached);
                Ok(SpillReader::Encrypted(ReaderWithCache::new(
                    cs_reader, cs_cache, cs_off,
                )))
            }
            _ => {
                let cs_reader = checksum::new_reader(file);
                Ok(SpillReader::Plain(ReaderWithCache::new(
                    cs_reader, cs_cache, cs_off,
                )))
            }
        }
    }

    /// Returns a sequential [`SectionReader`] spanning `[off, logical_len)`.
    // go: diskFileReaderWriter.getSectionReader L2 (#609 B2 SectionReader over SpillReader)
    pub fn get_section_reader(&self, off: i64) -> Result<SectionReader<SpillReader<'_>>, Error> {
        if off < 0 {
            return Err(Error::plain(format!(
                "negative section reader offset: {off}"
            )));
        }
        let reader = self.get_reader()?;
        let len = self.off_write.saturating_sub(off);
        Ok(SectionReader::new(reader, off, len))
    }

    /// Returns `&mut Self` as the unified `std::io::Write` writer so all write paths (including
    /// `WriteTo`) update the single `off_write` counter and `DiskTracker`.
    // go: diskFileReaderWriter.getWriter L2 (#609 B2 unified std::io::Write maintaining single off_write)
    pub fn get_writer(&mut self) -> &mut Self {
        self
    }

    /// Writes `write_data` through the checksum/encryption stack and updates `off_write` and
    /// `DiskTracker` exactly once.
    // go: diskFileReaderWriter.write L2 (#609 B2 writes via std::io::Write + structured quota error mapping)
    pub fn write_bytes(&mut self, write_data: &[u8]) -> Result<usize, Error> {
        self.write_all(write_data).map_err(|e| self.map_io_err(e))?;
        Ok(write_data.len())
    }

    /// Converts an `io::Error` returned by `std::io::Write` back to the exact structured
    /// `tidb_base::Error` if the failure originated from `DiskTracker::consume`.
    // glue: structured quota error recovery after std::io::Write
    pub fn map_io_err(&mut self, err: io::Error) -> Error {
        self.quota_err
            .take()
            .unwrap_or_else(|| Error::plain(err.to_string()))
    }

    /// Total logical user bytes written to this spill file.
    // glue: accessor for single authoritative offWrite
    pub fn logical_len(&self) -> i64 {
        self.off_write
    }

    /// Underlying temporary file path while open.
    // glue: accessor for tests and diagnostics
    pub fn path(&self) -> Option<&Path> {
        self.temp_path.as_deref()
    }

    /// Whether the spill file is currently open.
    // glue: accessor
    pub fn is_open(&self) -> bool {
        self.file.is_some()
    }

    /// Finalizes and flushes all buffered checksum and encryption blocks (including any partial
    /// tail block) to the underlying OS file without deleting it.
    ///
    /// Note: once a partial checksum block (`< 1020B`) has been flushed to disk, further writes
    /// are rejected because appending after a short block would misalign 1024B random-access
    /// checksum offsets. Callers needing interleaved writes and reads do not need to flush:
    /// [`Self::get_reader`] transparently reads unflushed tail bytes from memory caches.
    // glue: finalize-only flush
    pub fn flush_file(&mut self) -> Result<(), Error> {
        let Some(csw) = self.checksum_writer.as_mut() else {
            return Err(Error::plain("spill file is closed"));
        };
        let had_partial = csw.buffered() > 0 && csw.buffered() < checksum::CHECKSUM_PAYLOAD_SIZE;
        csw.flush_buf().map_err(|e| Error::plain(e.to_string()))?;
        csw.inner_mut()
            .flush()
            .map_err(|e| Error::plain(e.to_string()))?;
        if had_partial {
            self.finalized = true;
        }
        Ok(())
    }

    /// Closes the file handle, deletes the temporary file on disk, and releases all bytes
    /// accounted by this `SpillFile` from `DiskTracker`.
    // glue: explicit cleanup (idempotent with Drop)
    pub fn close(&mut self) -> Result<(), Error> {
        self.close_and_release();
        Ok(())
    }

    // glue: shared RAII close + unlink + DiskTracker release
    fn close_and_release(&mut self) {
        self.checksum_writer = None;
        self.file = None;
        self.temp_path = None;
        if self.tracked_bytes != 0 {
            let bytes = self.tracked_bytes;
            self.tracked_bytes = 0;
            if let Some(tracker) = &self.disk_tracker {
                let _ = tracker.consume(-bytes);
            }
        }
    }
}

impl Write for SpillFile {
    // glue: unified Write::write maintaining single logical_len and DiskTracker quota check
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.finalized {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot write to spill file after partial-block flush",
            ));
        }
        let len = buf.len() as i64;
        if let Some(tracker) = &self.disk_tracker {
            self.tracked_bytes += len;
            if let Err(err) = tracker.consume(len) {
                // Immediately refund unwritten bytes so global disk quota is not inflated if the
                // caller keeps the errored SpillFile alive until Close/Drop.
                self.tracked_bytes -= len;
                let _ = tracker.consume(-len);
                let msg = err.to_string();
                self.quota_err = Some(err);
                return Err(io::Error::other(msg));
            }
        }
        let Some(csw) = self.checksum_writer.as_mut() else {
            if let Some(tracker) = &self.disk_tracker {
                self.tracked_bytes -= len;
                let _ = tracker.consume(-len);
            }
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "spill file is closed",
            ));
        };
        match csw.write(buf) {
            Ok(n) => {
                let written = n as i64;
                if written < len {
                    let refund = len - written;
                    if let Some(tracker) = &self.disk_tracker {
                        self.tracked_bytes -= refund;
                        let _ = tracker.consume(-refund);
                    }
                }
                self.off_write += written;
                Ok(n)
            }
            Err(e) => {
                if let Some(tracker) = &self.disk_tracker {
                    self.tracked_bytes -= len;
                    let _ = tracker.consume(-len);
                }
                Err(e)
            }
        }
    }

    // glue: safe no-op for mid-stream io::Write::flush so generic writers never emit misaligned
    // partial checksum blocks; use `flush_file` to finalize tail blocks to disk.
    fn flush(&mut self) -> io::Result<()> {
        if self.checksum_writer.is_none() {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "spill file is closed",
            ));
        }
        Ok(())
    }
}

impl Drop for SpillFile {
    // glue: #609 B2 RAII cleanup guarantees 0 leaked temp files and 0 leaked DiskTracker bytes
    fn drop(&mut self) {
        self.close_and_release();
    }
}

#[cfg(test)]
mod spill_file_tests {
    use std::io::{Read, Write};
    use std::sync::Arc;

    use tidb_memory::action::{ActionOnExceed, ActionRef, BaseOOMAction, DefPanicPriority};
    use tidb_memory::disk;
    use tidb_memory::tracker::{LabelForGlobalStorage, Tracker};

    use super::*;

    struct QuotaPanicAction {
        base: BaseOOMAction,
    }

    impl ActionOnExceed for QuotaPanicAction {
        fn action(&self, _t: &Arc<Tracker>) -> Result<(), Error> {
            Err(Error::plain("Out Of Quota For Local Temporary Space!"))
        }
        fn set_fallback(&self, a: Option<ActionRef>) {
            self.base.set_fallback(a);
        }
        fn get_fallback(&self) -> Option<ActionRef> {
            self.base.get_fallback()
        }
        fn get_priority(&self) -> i64 {
            DefPanicPriority
        }
        fn set_finished(&self) {
            self.base.set_finished();
        }
        fn is_finished(&self) -> bool {
            self.base.is_finished()
        }
    }

    #[test]
    fn spill_file_permissions_roundtrip_unflushed_tail_and_drop_cleanup() {
        let dir = tempfile::tempdir().expect("tempdir");

        for encrypt in [false, true] {
            let tracker = disk::new_tracker(1, -1);
            let payload: Vec<u8> = (0..5432u32).map(|i| (i % 251) as u8).collect();
            let path_copy;
            {
                let mut sf = SpillFile::create_in(
                    dir.path(),
                    "spill_test_",
                    encrypt,
                    Some(Arc::clone(&tracker)),
                )
                .expect("create SpillFile");
                path_copy = sf.path().expect("open path").to_path_buf();
                assert!(path_copy.exists());

                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let mode = std::fs::metadata(&path_copy)
                        .expect("stat")
                        .permissions()
                        .mode()
                        & 0o777;
                    assert_eq!(mode, 0o600, "spill file must be mode 0600");
                }

                // Write via both write_bytes and std::io::Write::write_all; single logical_len must match.
                let split = 2500;
                sf.write_bytes(&payload[..split]).expect("write_bytes");
                sf.get_writer()
                    .write_all(&payload[split..])
                    .expect("Write::write_all");
                assert_eq!(sf.logical_len(), payload.len() as i64);
                assert_eq!(tracker.bytes_consumed(), payload.len() as i64);

                // Read back BEFORE flushing (exercises both flushed blocks and unflushed tail caches!).
                let mut read_back = vec![0u8; payload.len()];
                let mut sec = sf.get_section_reader(0).expect("section reader");
                sec.read_exact(&mut read_back).expect("read_exact");
                assert_eq!(read_back, payload);

                // Random offset slice spanning flushed -> cached boundary.
                let off = 4090i64;
                let mut tail = Vec::new();
                sf.get_section_reader(off)
                    .expect("tail reader")
                    .read_to_end(&mut tail)
                    .expect("read_to_end");
                assert_eq!(tail, &payload[off as usize..]);

                // If encrypted, flush and verify ciphertext on disk differs from plaintext.
                if encrypt {
                    sf.flush_file().expect("flush");
                    let raw = std::fs::read(&path_copy).expect("read raw file");
                    assert!(
                        !raw.windows(64).any(|w| w == &payload[..64]),
                        "encrypted spill file leaked plaintext"
                    );
                }
            }
            // Drop must delete temp file and zero DiskTracker.
            assert!(
                !path_copy.exists(),
                "SpillFile::drop must delete temp file {path_copy:?}"
            );
            assert_eq!(
                tracker.bytes_consumed(),
                0,
                "SpillFile::drop must release DiskTracker bytes"
            );
        }
    }

    #[test]
    fn spill_file_quota_exceeded_propagates_exact_error_and_cleans_up_on_drop() {
        let dir = tempfile::tempdir().expect("tempdir");
        let global = disk::new_global_tracker(LabelForGlobalStorage, 1024);
        global.set_action_on_exceed(Some(Arc::new(QuotaPanicAction {
            base: BaseOOMAction::default(),
        })));
        let local = disk::new_tracker(7, -1);
        local.attach_to(&global).expect("attach to global");

        let path_copy;
        {
            let mut sf =
                SpillFile::create_in(dir.path(), "quota_test_", false, Some(Arc::clone(&local)))
                    .expect("create SpillFile");
            path_copy = sf.path().expect("path").to_path_buf();

            sf.write_bytes(&[1u8; 512]).expect("within quota");
            assert_eq!(global.bytes_consumed(), 512);

            let err = sf
                .write_bytes(&[2u8; 600])
                .expect_err("must exceed 1024B quota");
            assert_eq!(err.to_string(), "Out Of Quota For Local Temporary Space!");
            // Unwritten 600B must be refunded immediately, leaving only the committed 512B until Drop.
            assert_eq!(local.bytes_consumed(), 512);
            assert_eq!(global.bytes_consumed(), 512);
        }
        // After drop on error path, file is deleted and both trackers return to 0.
        assert!(!path_copy.exists());
        assert_eq!(local.bytes_consumed(), 0);
        assert_eq!(global.bytes_consumed(), 0);
    }

    #[test]
    fn spill_file_rejects_negative_offset_and_preserves_alignment_across_write_flush() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut sf = SpillFile::create_in(dir.path(), "align_test_", false, None).unwrap();

        // Negative section offset must be rejected rather than clamping to 0.
        assert!(sf.get_section_reader(-1).is_err());

        // Calling std::io::Write::flush mid-stream must NOT emit a partial checksum block that
        // corrupts subsequent writes.
        sf.get_writer().write_all(&[b'a'; 500]).unwrap();
        sf.get_writer().flush().unwrap();
        sf.get_writer().write_all(&[b'b'; 1500]).unwrap();

        let mut out = vec![0u8; 2000];
        sf.get_section_reader(0)
            .unwrap()
            .read_exact(&mut out)
            .unwrap();
        assert_eq!(&out[..500], &[b'a'; 500]);
        assert_eq!(&out[500..], &[b'b'; 1500]);

        // After finalize-only flush_file() with a partial tail, further writes are rejected.
        sf.flush_file().unwrap();
        assert!(sf.write_bytes(b"more").is_err());
    }

    #[test]
    fn spill_file_detects_on_disk_corruption() {
        let dir = tempfile::tempdir().expect("tempdir");
        for encrypt in [false, true] {
            let mut sf = SpillFile::create_in(dir.path(), "corrupt_test_", encrypt, None)
                .expect("create SpillFile");
            let data = vec![b'A'; 3000];
            sf.write_bytes(&data).expect("write");
            sf.flush_file().expect("flush");

            // Flip 1 byte in block 0 on disk.
            let path = sf.path().expect("path").to_path_buf();
            let mut raw = std::fs::read(&path).expect("read raw");
            raw[100] ^= 0x01;
            std::fs::write(&path, &raw).expect("write corrupted raw");

            let mut out = vec![0u8; 100];
            let err = sf
                .get_reader()
                .expect("reader")
                .read_at(&mut out, 0)
                .expect_err("corrupted block must fail checksum");
            assert_eq!(err.to_string(), checksum::ERR_CHECKSUM_FAIL);
        }
    }
}
