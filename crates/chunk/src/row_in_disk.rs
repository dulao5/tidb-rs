//! go-file: pkg/util/chunk/row_in_disk.go
//!
//! Temporary row-oriented disk container for spilled rows (block D01.10, Part 3 / `SP3`).
//!
//! Stores rows sequentially in two [`SpillFile`]s (`#609 B2`: 1024B CRC-32 checksum blocks,
//! optional AES-128-CTR encryption, mode `0600` RAII temp files, single authoritative `off_write`
//! / `logical_len`, and `DiskTracker` quota enforcement):
//! - `dataFile`: row records (`[sizesOfColumns: [i64; num_cols] (-1 for NULL)][non-NULL raw cells]`)
//! - `offsetFile`: 8-byte little-endian logical byte offsets into `dataFile`, one per row.
//!
//! Concurrent random reads (`GetRow`, `GetRowAndAppendToChunk`, `GetChunk`) take a shared
//! `RwLock::read()` and perform positional `pread` via `SpillFile::get_section_reader` with zero
//! lock contention. Wire format matches Go TiDB v8.5.8 64-bit little-endian layout with 0 `unsafe`.

// Go identifiers for package-level constants (M-GONAME).
#![allow(non_upper_case_globals)]

use std::borrow::Borrow;
use std::io::{self, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::RwLock;
use tidb_base::{Error, errors};
use tidb_memory::disk;
use tidb_memory::tracker::{LabelForChunkDataInDiskByRows, Tracker, new_tracker};
use tidb_parser::types::FieldType;

use crate::checksum::ReadAt;
use crate::chunk::{Chunk, new_chunk_with_capacity};
use crate::chunk_util::SpillFile;
use crate::list::RowPtr;
use crate::row::{Row, RowHandle};

const defaultChunkDataInDiskByRowsPath: &str = "chunk.DataInDiskByRows";
const defaultChunkDataInDiskByRowsOffsetPath: &str = "chunk.DataInDiskByRowsOffset";

struct DataInDiskByRowsInner {
    num_rows_of_each_chunk: Vec<usize>,
    row_num_of_each_chunk_first_row: Vec<usize>,
    total_num_rows: usize,
    data_file: Option<SpillFile>,
    offset_file: Option<SpillFile>,
}

impl std::fmt::Debug for DataInDiskByRowsInner {
    // glue: manual Debug since SpillFile does not derive Debug
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DataInDiskByRowsInner")
            .field("num_chunks", &self.num_rows_of_each_chunk.len())
            .field("total_num_rows", &self.total_num_rows)
            .field("has_data_file", &self.data_file.is_some())
            .field("has_offset_file", &self.offset_file.is_some())
            .finish()
    }
}

/// DataInDiskByRows represents some data stored in temporary disk.
/// These data are stored in row format, so they can only be restored by rows.
#[derive(Debug)]
pub struct DataInDiskByRows {
    field_types: Vec<FieldType>,
    disk_tracker: Arc<Tracker>,
    /// Optional isolated temp-dir / encryption overrides for unit tests so parallel tests do not
    /// race on process-wide global config. `None` in production.
    temp_dir_override: Option<PathBuf>,
    encrypt_override: Option<bool>,
    closed: AtomicBool,
    inner: RwLock<DataInDiskByRowsInner>,
}

/// NewDataInDiskByRows creates a new DataInDiskByRows with field types.
// go: NewDataInDiskByRows L1
pub fn new_data_in_disk_by_rows<F: Borrow<FieldType>>(field_types: &[F]) -> DataInDiskByRows {
    DataInDiskByRows {
        field_types: field_types.iter().map(|ft| ft.borrow().clone()).collect(),
        // TODO(fengliyuan): set the quota of disk usage.
        disk_tracker: new_tracker(LabelForChunkDataInDiskByRows, -1),
        temp_dir_override: None,
        encrypt_override: None,
        closed: AtomicBool::new(false),
        inner: RwLock::new(DataInDiskByRowsInner {
            num_rows_of_each_chunk: Vec::new(),
            row_num_of_each_chunk_first_row: Vec::new(),
            total_num_rows: 0,
            data_file: None,
            offset_file: None,
        }),
    }
}

/// Creates a [`DataInDiskByRows`] targeting an explicit directory and encryption mode without
/// touching process-wide global configuration (used by isolated unit and integration tests).
// glue: isolated constructor for parallel tests
pub fn new_data_in_disk_by_rows_in_dir<F: Borrow<FieldType>>(
    field_types: &[F],
    dir: &Path,
    encrypt: bool,
) -> DataInDiskByRows {
    let mut l = new_data_in_disk_by_rows(field_types);
    l.temp_dir_override = Some(dir.to_path_buf());
    l.encrypt_override = Some(encrypt);
    l
}

impl DataInDiskByRows {
    // go: DataInDiskByRows.initDiskFile L2 (uses SpillFile::init_with_file_name with DiskTracker accounting)
    fn init_disk_file(&self, inner: &mut DataInDiskByRowsInner) -> Result<(), Error> {
        let label = self.disk_tracker.label();
        let data_name = format!("{defaultChunkDataInDiskByRowsPath}{label}");
        let offset_name = format!("{defaultChunkDataInDiskByRowsOffsetPath}{label}");

        let (data_file, offset_file) = match (&self.temp_dir_override, self.encrypt_override) {
            (Some(dir), Some(encrypt)) => {
                let df = SpillFile::create_in(
                    dir,
                    &data_name,
                    encrypt,
                    Some(Arc::clone(&self.disk_tracker)),
                )?;
                let of = SpillFile::create_in(
                    dir,
                    &offset_name,
                    encrypt,
                    Some(Arc::clone(&self.disk_tracker)),
                )?;
                (df, of)
            }
            _ => {
                disk::check_and_init_temp_dir()?;
                let df = SpillFile::init_with_file_name(
                    &data_name,
                    Some(Arc::clone(&self.disk_tracker)),
                )?;
                let of = SpillFile::init_with_file_name(
                    &offset_name,
                    Some(Arc::clone(&self.disk_tracker)),
                )?;
                (df, of)
            }
        };

        inner.data_file = Some(data_file);
        inner.offset_file = Some(offset_file);
        Ok(())
    }

    /// Len returns the number of rows in DataInDiskByRows.
    // go: DataInDiskByRows.Len L1
    pub fn len(&self) -> usize {
        self.inner.read().total_num_rows
    }

    /// Returns whether the container holds zero rows.
    // glue: clippy::len_without_is_empty companion to Len
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// GetDiskTracker returns the disk tracker of this List.
    // go: DataInDiskByRows.GetDiskTracker L1
    pub fn get_disk_tracker(&self) -> &Arc<Tracker> {
        &self.disk_tracker
    }

    /// Add adds a chunk to the DataInDiskByRows. Caller must make sure the input chk is not empty
    /// and has the same field types.
    // go: DataInDiskByRows.Add L2 (SpillFile::write maintains single logical_len and DiskTracker accounting; atomic metadata update)
    pub fn add(&self, chk: &Chunk) -> Result<(), Error> {
        if chk.num_rows() == 0 {
            return Err(errors::new(
                "chunk appended to List should have at least 1 row",
            ));
        }
        if self.closed.load(Ordering::Acquire) {
            return Err(errors::new("DataInDiskByRows is closed"));
        }
        let mut inner = self.inner.write();
        if self.closed.load(Ordering::Acquire) {
            return Err(errors::new("DataInDiskByRows is closed"));
        }
        if inner.data_file.is_none() {
            self.init_disk_file(&mut inner)?;
        }

        // Append data via SpillFile::get_writer() (updates single logical_len & DiskTracker).
        let offsets_of_rows = {
            let data_file = inner
                .data_file
                .as_mut()
                .expect("init_disk_file populated data_file");
            let mut chk_in_disk = ChunkInDisk {
                chk,
                off_write: data_file.logical_len(),
                offsets_of_rows: OffsetsOfRows(Vec::new()),
            };
            if let Err(io_err) = chk_in_disk.write_to(data_file.get_writer()) {
                return Err(data_file.map_io_err(io_err));
            }
            chk_in_disk.get_offsets_of_rows()
        };

        // Append offsets via SpillFile::get_writer() (updates single logical_len & DiskTracker).
        {
            let offset_file = inner
                .offset_file
                .as_mut()
                .expect("init_disk_file populated offset_file");
            if let Err(io_err) = offsets_of_rows.write_to(offset_file.get_writer()) {
                return Err(offset_file.map_io_err(io_err));
            }
        }

        let num_rows = offsets_of_rows.0.len();
        let first_row = inner.total_num_rows;
        inner.num_rows_of_each_chunk.push(num_rows);
        inner.row_num_of_each_chunk_first_row.push(first_row);
        inner.total_num_rows += num_rows;
        Ok(())
    }

    /// GetChunk gets a Chunk from the DataInDiskByRows by chkIdx.
    // go: DataInDiskByRows.GetChunk L2 (synchronous BufReader loop instead of Go's per-call goroutine+channel [M-GO])
    pub fn get_chunk(&self, chk_idx: usize) -> Result<Chunk, Error> {
        let inner = self.inner.read();
        let chk_size = *inner.num_rows_of_each_chunk.get(chk_idx).ok_or_else(|| {
            errors::new(format!(
                "chunk index {chk_idx} out of range (num_chunks={})",
                inner.num_rows_of_each_chunk.len()
            ))
        })?;
        let first_row_offset = Self::get_offset_locked(&inner, chk_idx as u32, 0)?;
        let data_file = inner
            .data_file
            .as_ref()
            .ok_or_else(|| errors::new("spill data file is closed"))?;

        let mut reader = BufReader::new(data_file.get_section_reader(first_row_offset)?);
        let mut chk = new_chunk_with_capacity(&self.field_types, chk_size);
        let mut format = RowInDisk {
            num_col: self.field_types.len(),
            row: DiskFormatRow::default(),
        };
        for _ in 0..chk_size {
            format
                .read_from(&mut reader)
                .map_err(|e| Error::plain(e.to_string()))?;
            let (_, next_chk) = format.row.to_row(&self.field_types, Some(chk))?;
            chk = next_chk;
        }
        Ok(chk)
    }

    /// GetRow gets a Row from the DataInDiskByRows by RowPtr.
    // go: DataInDiskByRows.GetRow L2 (returns owned RowHandle carrying Arc<Chunk> [M-ROW])
    pub fn get_row(&self, ptr: RowPtr) -> Result<RowHandle, Error> {
        let (idx, chk) = self.get_row_and_append_to_chunk(ptr, None)?;
        Ok(RowHandle::new(Arc::new(chk), idx))
    }

    /// GetRowAndAppendToChunk gets a Row from the DataInDiskByRows by RowPtr and appends it to
    /// `chk` (allocating a new 1024-row chunk if `chk` is `None` or full). Returns `(row_idx, chk)`.
    // go: DataInDiskByRows.GetRowAndAppendToChunk L2 (takes Option<Chunk> and returns (row_idx, Chunk) [M-ROW])
    pub fn get_row_and_append_to_chunk(
        &self,
        ptr: RowPtr,
        chk: Option<Chunk>,
    ) -> Result<(usize, Chunk), Error> {
        let inner = self.inner.read();
        let off = Self::get_offset_locked(&inner, ptr.chk_idx, ptr.row_idx)?;
        let data_file = inner
            .data_file
            .as_ref()
            .ok_or_else(|| errors::new("spill data file is closed"))?;
        let mut reader = data_file.get_section_reader(off)?;
        let mut format = RowInDisk {
            num_col: self.field_types.len(),
            row: DiskFormatRow::default(),
        };
        format
            .read_from(&mut reader)
            .map_err(|e| Error::plain(e.to_string()))?;
        format.row.to_row(&self.field_types, chk)
    }

    // go: DataInDiskByRows.getOffset L2 (safe from_le_bytes + bounds check on chk_idx/row_idx)
    fn get_offset_locked(
        inner: &DataInDiskByRowsInner,
        chk_idx: u32,
        row_idx: u32,
    ) -> Result<i64, Error> {
        let ci = chk_idx as usize;
        let ri = row_idx as usize;
        let num_rows = *inner.num_rows_of_each_chunk.get(ci).ok_or_else(|| {
            errors::new(format!(
                "chunk index {ci} out of range (num_chunks={})",
                inner.num_rows_of_each_chunk.len()
            ))
        })?;
        if ri >= num_rows {
            return Err(errors::new(format!(
                "row index {ri} out of range for chunk {ci} (num_rows={num_rows})"
            )));
        }
        let offset_in_offset_file = inner.row_num_of_each_chunk_first_row[ci] + ri;
        let byte_off = (offset_in_offset_file as i64)
            .checked_mul(8)
            .ok_or_else(|| errors::new("offset file byte position overflow"))?;
        let offset_file = inner
            .offset_file
            .as_ref()
            .ok_or_else(|| errors::new("spill offset file is closed"))?;
        let mut reader = offset_file.get_section_reader(byte_off)?;
        let mut b = [0u8; 8];
        if let Err(err) = reader.read_exact(&mut b) {
            if err.kind() == io::ErrorKind::UnexpectedEof {
                return Err(errors::new(
                    "The file spilled is broken, can not get data offset from the disk",
                ));
            }
            return Err(Error::plain(err.to_string()));
        }
        Ok(i64::from_le_bytes(b))
    }

    /// NumRowsOfChunk returns the number of rows of a chunk in the DataInDiskByRows.
    // go: DataInDiskByRows.NumRowsOfChunk L1
    pub fn num_rows_of_chunk(&self, chk_id: usize) -> usize {
        self.inner.read().num_rows_of_each_chunk[chk_id]
    }

    /// NumChunks returns the number of chunks in the DataInDiskByRows.
    // go: DataInDiskByRows.NumChunks L1
    pub fn num_chunks(&self) -> usize {
        self.inner.read().num_rows_of_each_chunk.len()
    }

    /// Close releases the disk resource (both `dataFile` and `offsetFile`).
    // go: DataInDiskByRows.Close L2 (delegates fd close, unlink, and DiskTracker release to SpillFile RAII; marks closed so subsequent Add errors without creating a new file)
    pub fn close(&self) -> Result<(), Error> {
        let mut inner = self.inner.write();
        self.closed.store(true, Ordering::Release);
        if let Some(mut df) = inner.data_file.take() {
            let _ = df.close();
        }
        if let Some(mut of) = inner.offset_file.take() {
            let _ = of.close();
        }
        let consumed = self.disk_tracker.bytes_consumed();
        if consumed != 0 {
            let _ = self.disk_tracker.consume(-consumed);
        }
        Ok(())
    }

    /// Returns `(data_file_path, offset_file_path)` while open (for tests).
    // glue: test accessor for backing spill file paths
    #[cfg(test)]
    pub(crate) fn file_paths(&self) -> (Option<PathBuf>, Option<PathBuf>) {
        let inner = self.inner.read();
        (
            inner
                .data_file
                .as_ref()
                .and_then(|f| f.path().map(Path::to_path_buf)),
            inner
                .offset_file
                .as_ref()
                .and_then(|f| f.path().map(Path::to_path_buf)),
        )
    }

    /// Flushes both backing spill files to disk (for corruption tests).
    // glue: test helper to flush buffered blocks before on-disk byte corruption
    #[cfg(test)]
    pub(crate) fn flush_files_for_test(&self) -> Result<(), Error> {
        let mut inner = self.inner.write();
        if let Some(df) = inner.data_file.as_mut() {
            df.flush_file()?;
        }
        if let Some(of) = inner.offset_file.as_mut() {
            of.flush_file()?;
        }
        Ok(())
    }

    /// Reads directly from the data file's `SpillReader` (for `ReaderWithCache` boundary tests).
    // glue: test helper exercising SpillFile::get_reader() / ReaderWithCache
    #[cfg(test)]
    pub(crate) fn read_data_at_for_test(&self, buf: &mut [u8], off: u64) -> Result<usize, Error> {
        let inner = self.inner.read();
        let df = inner
            .data_file
            .as_ref()
            .ok_or_else(|| errors::new("spill data file is closed"))?;
        let r = df.get_reader()?;
        r.read_at(buf, off).map_err(|e| Error::plain(e.to_string()))
    }
}

/// chunkInDisk represents a chunk in disk format. Each row of the chunk is serialized in sequence:
/// `[sizesOfColumns: [i64; num_cols] (-1 for NULL)][non-NULL column raw bytes...]`.
struct ChunkInDisk<'a> {
    chk: &'a Chunk,
    off_write: i64,
    offsets_of_rows: OffsetsOfRows,
}

struct OffsetsOfRows(Vec<i64>);

impl OffsetsOfRows {
    /// WriteTo serializes the offsetsOfRows as 64-bit little-endian integers and writes to `w`.
    // go: offsetsOfRows.WriteTo L2 (safe little-endian to_le_bytes instead of unsafe i64SliceToBytes)
    fn write_to<W: Write>(&self, w: &mut W) -> io::Result<i64> {
        let mut buf = Vec::with_capacity(self.0.len() * 8);
        for &off in &self.0 {
            buf.extend_from_slice(&off.to_le_bytes());
        }
        w.write_all(&buf)?;
        Ok(buf.len() as i64)
    }
}

impl ChunkInDisk<'_> {
    /// WriteTo serializes the chunk into row-oriented disk format and writes to `w`.
    // go: chunkInDisk.WriteTo L1
    fn write_to<W: Write>(&mut self, w: &mut W) -> io::Result<i64> {
        let num_rows = self.chk.num_rows();
        self.offsets_of_rows = OffsetsOfRows(Vec::with_capacity(num_rows));
        let mut written: i64 = 0;
        let mut format = DiskFormatRow::default();
        for row_idx in 0..num_rows {
            convert_from_row(self.chk.get_row(row_idx), &mut format);
            self.offsets_of_rows.0.push(self.off_write + written);
            let n = RowInDisk::write_format(&format, w)?;
            written += n;
        }
        Ok(written)
    }

    /// getOffsetsOfRows gets the offset of each row.
    // go: chunkInDisk.getOffsetsOfRows L1
    fn get_offsets_of_rows(self) -> OffsetsOfRows {
        self.offsets_of_rows
    }
}

/// rowInDisk represents a Row in format of diskFormatRow.
struct RowInDisk {
    num_col: usize,
    row: DiskFormatRow,
}

impl RowInDisk {
    /// WriteTo serializes a row into `[sizesOfColumns LE][non-NULL cell bytes]` and writes to `w`.
    // go: rowInDisk.WriteTo L2 (safe little-endian to_le_bytes instead of unsafe i64SliceToBytes)
    fn write_format<W: Write>(row: &DiskFormatRow, w: &mut W) -> io::Result<i64> {
        let mut written: i64 = 0;
        let mut header = Vec::with_capacity(row.sizes_of_columns.len() * 8);
        for &sz in &row.sizes_of_columns {
            header.extend_from_slice(&sz.to_le_bytes());
        }
        w.write_all(&header)?;
        written += header.len() as i64;
        for cell in &row.cells {
            w.write_all(cell)?;
            written += cell.len() as i64;
        }
        Ok(written)
    }

    /// ReadFrom reads serialized row data from `r` into `self.row`.
    // go: rowInDisk.ReadFrom L2 (safe little-endian from_le_bytes + bounds check on cell size)
    fn read_from<R: Read>(&mut self, r: &mut R) -> io::Result<i64> {
        let header_bytes = self
            .num_col
            .checked_mul(8)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "column count overflow"))?;
        let mut b = vec![0u8; header_bytes];
        r.read_exact(&mut b)?;
        let mut n = header_bytes as i64;

        self.row.sizes_of_columns.clear();
        self.row.sizes_of_columns.reserve(self.num_col);
        for chunk in b.as_chunks::<8>().0 {
            self.row.sizes_of_columns.push(i64::from_le_bytes(*chunk));
        }

        self.row.cells.clear();
        self.row.cells.reserve(self.num_col);
        for &size in &self.row.sizes_of_columns {
            if size == -1 {
                continue;
            }
            let cell_len = usize::try_from(size).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("corrupted spilled row: invalid column size {size}"),
                )
            })?;
            let mut cell = vec![0u8; cell_len];
            r.read_exact(&mut cell)?;
            n += cell_len as i64;
            self.row.cells.push(cell);
        }
        Ok(n)
    }
}

/// diskFormatRow represents a row in disk format (`-1` in `sizes_of_columns` denotes NULL).
#[derive(Default)]
struct DiskFormatRow {
    sizes_of_columns: Vec<i64>,
    cells: Vec<Vec<u8>>,
}

/// convertFromRow serializes one row of a chunk to `DiskFormatRow`.
// go: convertFromRow L1
fn convert_from_row(row: Row<'_>, reuse: &mut DiskFormatRow) {
    let num_cols = row.chunk().num_cols();
    reuse.sizes_of_columns.clear();
    reuse.cells.clear();
    if reuse.sizes_of_columns.capacity() < num_cols {
        reuse
            .sizes_of_columns
            .reserve(num_cols - reuse.sizes_of_columns.len());
    }
    if reuse.cells.capacity() < num_cols {
        reuse.cells.reserve(num_cols - reuse.cells.len());
    }
    for col_idx in 0..num_cols {
        if row.is_null(col_idx) {
            reuse.sizes_of_columns.push(-1);
        } else {
            let cell = row.get_raw(col_idx);
            reuse.sizes_of_columns.push(cell.len() as i64);
            reuse.cells.push(cell.to_vec());
        }
    }
}

impl DiskFormatRow {
    /// toRow deserializes `DiskFormatRow` and appends it to `chk` (allocating a fresh 1024-row
    /// chunk when `chk` is `None` or full). Returns `(row_idx, chk)`.
    // go: diskFormatRow.toRow L2 (returns (row_idx, Chunk) using ElemBuf::write; handles 0-column virtual rows [M-ROW])
    fn to_row(&self, fields: &[FieldType], chk: Option<Chunk>) -> Result<(usize, Chunk), Error> {
        let mut chk = match chk {
            Some(c) if !c.is_full() => {
                debug_assert!(
                    c.sel().is_none(),
                    "DiskFormatRow::to_row expects an unselected destination chunk"
                );
                c
            }
            _ => new_chunk_with_capacity(fields, 1024),
        };
        if fields.is_empty() {
            chk.num_virtual_rows += 1;
            let idx = chk.num_rows() - 1;
            return Ok((idx, chk));
        }
        if self.sizes_of_columns.len() != fields.len() {
            return Err(errors::new(format!(
                "corrupted spilled row: expected {} columns, got {}",
                fields.len(),
                self.sizes_of_columns.len()
            )));
        }
        let mut cell_off = 0usize;
        for (col_idx, &size) in self.sizes_of_columns.iter().enumerate() {
            let col = chk.column_mut(col_idx);
            if size == -1 {
                col.append_null();
            } else {
                let cell = self.cells.get(cell_off).ok_or_else(|| {
                    errors::new("corrupted spilled row: missing non-null cell data")
                })?;
                if col.is_fixed() {
                    if cell.len() != col.elem_len() {
                        return Err(errors::new(format!(
                            "corrupted spilled row: fixed col {col_idx} expected {} bytes, got {}",
                            col.elem_len(),
                            cell.len()
                        )));
                    }
                    col.elem_buf
                        .as_mut()
                        .expect("fixed column has elem_buf")
                        .write(cell);
                    col.finish_append_fixed();
                } else {
                    col.append_bytes(cell);
                }
                cell_off += 1;
            }
        }
        let idx = chk.num_rows() - 1;
        Ok((idx, chk))
    }
}

/// ReaderWithCache helps to read data that has not been flushed to the underlying layer.
/// By using ReaderWithCache, callers can keep writing to a spill file even after reading.
pub struct ReaderWithCache<'a, R: ReadAt> {
    r: R,
    cache_off: u64,
    cache: &'a [u8],
}

/// NewReaderWithCache returns a ReaderWithCache.
// go: NewReaderWithCache L1
pub fn new_reader_with_cache<'a, R: ReadAt>(
    r: R,
    cache: &'a [u8],
    cache_off: i64,
) -> ReaderWithCache<'a, R> {
    ReaderWithCache::new(r, cache, cache_off)
}

impl<'a, R: ReadAt> ReaderWithCache<'a, R> {
    // glue: inherent constructor forwarding to NewReaderWithCache
    pub fn new(r: R, cache: &'a [u8], cache_off: i64) -> Self {
        Self {
            r,
            cache_off: u64::try_from(cache_off).unwrap_or(0),
            cache,
        }
    }
}

impl<R: ReadAt> ReadAt for ReaderWithCache<'_, R> {
    /// ReadAt reads bytes at `off`, transparently serving any unflushed tail from `self.cache`.
    // go: ReaderWithCache.ReadAt L2 (Rust ReadAt returns Ok(n) on EOF instead of (n, io::EOF); computes `cur_off = off + read_cnt` and returns early if `cur_off < cache_off` instead of Go's `beg = max(0, off - cacheOff)`, avoiding wrong-offset cache splicing on a short underlying read before `cache_off`)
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

const _: () = {
    // glue: compile-time Send + Sync check for concurrent readers (RowContainer / ProbeWorkerV1 / CTE)
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<DataInDiskByRows>();
};

#[cfg(test)]
mod tests {
    use std::fs::{self, OpenOptions};
    use std::io::{Seek as _, SeekFrom};
    use std::thread;

    use tidb_base::mysql::{
        TypeDatetime, TypeDouble, TypeDuration, TypeEnum, TypeFloat, TypeJSON, TypeLonglong,
        TypeNewDecimal, TypeSet, TypeString, TypeTiDBVectorFloat32, TypeVarchar,
    };
    use tidb_memory::action::{ActionOnExceed, ActionRef, BaseOOMAction};
    use tidb_memory::tracker::new_tracker as new_mem_tracker;
    use tidb_types::MyDecimal;
    use tidb_types::enum_type::Enum;
    use tidb_types::field_type::new_field_type;
    use tidb_types::json::parse_binary_json_from_string;
    use tidb_types::set_type::Set;
    use tidb_types::time::{Duration, from_date_checked, new_time};
    use tidb_types::vector::parse_vector_float32;

    use super::*;
    use crate::chunk::new as new_chunk;

    fn all_field_types() -> Vec<FieldType> {
        vec![
            new_field_type(TypeLonglong),
            new_field_type(TypeFloat),
            new_field_type(TypeDouble),
            new_field_type(TypeNewDecimal),
            new_field_type(TypeDatetime),
            new_field_type(TypeDuration),
            new_field_type(TypeVarchar),
            new_field_type(TypeJSON),
            new_field_type(TypeEnum),
            new_field_type(TypeSet),
            new_field_type(TypeTiDBVectorFloat32),
        ]
    }

    fn build_mixed_chunk(fts: &[FieldType], seed: i64, rows: usize) -> Chunk {
        let mut chk = new_chunk(fts, rows, rows.max(1));
        for r in 0..rows {
            let v = seed * 1000 + r as i64;
            // Every 4th row is all-NULL.
            if r % 4 == 0 {
                for c in 0..fts.len() {
                    chk.append_null(c);
                }
                continue;
            }
            // Mixed NULL + non-NULL columns including long VARCHAR crossing multiple 1024B blocks.
            if r % 3 == 0 {
                chk.append_null(0);
            } else {
                chk.append_int64(0, v);
            }
            chk.append_float32(1, (v as f32) * 0.25);
            chk.append_float64(2, (v as f64) * 1.5);
            let mut dec = MyDecimal::default();
            dec.from_int(v * 100 + 3);
            chk.append_my_decimal(3, &dec);
            let (core, ok) = from_date_checked(
                2026,
                12,
                ((r % 28) + 1) as isize,
                (r % 24) as isize,
                (r % 60) as isize,
                (r % 60) as isize,
                (r as isize) * 7,
            );
            assert!(ok);
            chk.append_time(4, new_time(core, TypeDatetime, 6));
            chk.append_duration(
                5,
                Duration {
                    duration: (v % 86400) * 1_000_000_000,
                    fsp: 0,
                },
            );
            let repeat = if r % 11 == 1 { 2500 } else { (r * 17) % 120 };
            let s = format!("row-{seed}-{r}-{}", "z".repeat(repeat));
            chk.append_string(6, s.as_bytes());
            if r % 2 == 0 {
                let bj = parse_binary_json_from_string(
                    format!("{{\"id\":{v},\"tag\":\"r{r}\"}}").as_bytes(),
                )
                .unwrap();
                chk.append_json(7, &bj);
            } else {
                chk.append_null(7);
            }
            chk.append_enum(
                8,
                &Enum {
                    name: format!("e{}", r % 3).into_bytes(),
                    value: (r % 3 + 1) as u64,
                },
            );
            chk.append_set(
                9,
                &Set {
                    name: format!("s{}", r % 4).into_bytes(),
                    value: 1u64 << (r % 4),
                },
            );
            let vec = parse_vector_float32(
                format!("[{},{},-0.5]", v as f32, (r as f32) + 0.5).as_bytes(),
            )
            .unwrap();
            chk.append_vector_float32(10, &vec);
        }
        chk
    }

    fn assert_rows_equal(fts: &[FieldType], got: Row<'_>, want: Row<'_>, ctx: &str) {
        for (c, ft) in fts.iter().enumerate() {
            assert_eq!(
                got.is_null(c),
                want.is_null(c),
                "{ctx}: null mismatch at col {c}"
            );
            if want.is_null(c) {
                continue;
            }
            assert_eq!(
                got.get_raw(c),
                want.get_raw(c),
                "{ctx}: raw bytes mismatch at col {c}"
            );
            assert_eq!(
                got.get_datum(c, ft).to_string().unwrap(),
                want.get_datum(c, ft).to_string().unwrap(),
                "{ctx}: datum mismatch at col {c}"
            );
        }
    }

    #[test]
    fn empty_container_and_zero_row_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let fts = vec![new_field_type(TypeLonglong)];
        let l = new_data_in_disk_by_rows_in_dir(&fts, dir.path(), false);
        assert_eq!(l.len(), 0);
        assert!(l.is_empty());
        assert_eq!(l.num_chunks(), 0);
        assert_eq!(l.get_disk_tracker().label(), LabelForChunkDataInDiskByRows);
        assert_eq!(l.get_disk_tracker().bytes_consumed(), 0);

        let empty = new_chunk(&fts, 1, 1);
        let err = l.add(&empty).unwrap_err();
        assert!(
            err.to_string()
                .contains("chunk appended to List should have at least 1 row"),
            "unexpected error: {err}"
        );
        assert_eq!(l.file_paths(), (None, None));
        assert!(
            l.get_row(RowPtr {
                chk_idx: 0,
                row_idx: 0
            })
            .is_err()
        );
        assert!(l.get_chunk(0).is_err());
        l.close().unwrap();
    }

    #[test]
    fn roundtrip_all_types_mixed_null_long_rows_concurrent_reads_plain_and_encrypted() {
        let fts = all_field_types();
        for encrypt in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let l = Arc::new(new_data_in_disk_by_rows_in_dir(&fts, dir.path(), encrypt));

            let chks: Vec<Chunk> = (0..5)
                .map(|i| build_mixed_chunk(&fts, i as i64 + 1, 25 + i * 7))
                .collect();
            let mut total_rows = 0usize;
            for (ci, chk) in chks.iter().enumerate() {
                l.add(chk).unwrap();
                total_rows += chk.num_rows();
                assert_eq!(l.num_chunks(), ci + 1);
                assert_eq!(l.num_rows_of_chunk(ci), chk.num_rows());
                assert_eq!(l.len(), total_rows);

                // Immediate read right after Add (unflushed tail served by ReaderWithCache).
                let got_last = l
                    .get_row(RowPtr {
                        chk_idx: ci as u32,
                        row_idx: (chk.num_rows() - 1) as u32,
                    })
                    .unwrap();
                assert_rows_equal(
                    &fts,
                    got_last.row(),
                    chk.get_row(chk.num_rows() - 1),
                    &format!("encrypt={encrypt} immediate chk={ci}"),
                );
            }
            assert!(l.get_disk_tracker().bytes_consumed() > 0);
            let (data_path, offset_path) = l.file_paths();
            let data_path = data_path.expect("dataFile open");
            let offset_path = offset_path.expect("offsetFile open");
            assert!(data_path.exists());
            assert!(offset_path.exists());

            // Sequential GetChunk verification.
            for (ci, want_chk) in chks.iter().enumerate() {
                let got_chk = l.get_chunk(ci).unwrap();
                assert_eq!(got_chk.num_rows(), want_chk.num_rows());
                for ri in 0..want_chk.num_rows() {
                    assert_rows_equal(
                        &fts,
                        got_chk.get_row(ri),
                        want_chk.get_row(ri),
                        &format!("encrypt={encrypt} GetChunk chk={ci} row={ri}"),
                    );
                }
            }

            // GetRowAndAppendToChunk: fill an existing small-capacity chunk until full, then
            // verify automatic rollover into a fresh 1024-row chunk.
            let mut buf_chk = Some(new_chunk_with_capacity(&fts, 2));
            let mut checked = 0usize;
            for (ci, want_chk) in chks.iter().enumerate() {
                for ri in 0..want_chk.num_rows() {
                    let prev_was_full = buf_chk.as_ref().is_some_and(Chunk::is_full);
                    let (idx, next_chk) = l
                        .get_row_and_append_to_chunk(
                            RowPtr {
                                chk_idx: ci as u32,
                                row_idx: ri as u32,
                            },
                            buf_chk.take(),
                        )
                        .unwrap();
                    if prev_was_full {
                        assert_eq!(
                            idx, 0,
                            "rollover must allocate a fresh chunk starting at idx 0"
                        );
                        assert_eq!(next_chk.capacity(), 1024);
                    }
                    assert_rows_equal(
                        &fts,
                        next_chk.get_row(idx),
                        want_chk.get_row(ri),
                        &format!("encrypt={encrypt} append chk={ci} row={ri}"),
                    );
                    buf_chk = Some(next_chk);
                    checked += 1;
                }
            }
            assert_eq!(checked, total_rows);

            // 8 concurrent reader threads performing random GetRow (Go TestDataInDiskByRowsWithChecksum8).
            let chks_arc = Arc::new(chks);
            let fts_arc = Arc::new(fts.clone());
            let handles: Vec<_> = (0..8)
                .map(|tid| {
                    let l = Arc::clone(&l);
                    let chks = Arc::clone(&chks_arc);
                    let fts = Arc::clone(&fts_arc);
                    thread::spawn(move || {
                        for ci in (0..chks.len()).rev() {
                            let n = chks[ci].num_rows();
                            for step in 0..n {
                                let ri = (step * 7 + tid) % n;
                                let row = l
                                    .get_row(RowPtr {
                                        chk_idx: ci as u32,
                                        row_idx: ri as u32,
                                    })
                                    .unwrap();
                                assert_rows_equal(
                                    &fts,
                                    row.row(),
                                    chks[ci].get_row(ri),
                                    &format!("tid={tid} chk={ci} row={ri}"),
                                );
                            }
                        }
                    })
                })
                .collect();
            for h in handles {
                h.join().unwrap();
            }

            // Close must remove both dataFile and offsetFile and zero DiskTracker.
            l.close().unwrap();
            assert!(!data_path.exists());
            assert!(!offset_path.exists());
            assert_eq!(l.get_disk_tracker().bytes_consumed(), 0);
            assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
        }
    }

    /// Port of Go `testReaderWithCache` & `testReaderWithCacheNoFlush` (`row_in_disk_test.go:383-481`).
    #[test]
    fn reader_with_cache_boundaries_plain_and_encrypted() {
        let fts = vec![new_field_type(TypeString)];
        for encrypt in [false, true] {
            // 1. 1024B payload + 8B col size = 1032B: 1020B flushed to file + 12B in writer cache.
            {
                let dir = tempfile::tempdir().unwrap();
                let mut payload = Vec::with_capacity(1024);
                for _ in 0..102 {
                    payload.extend_from_slice(b"0123456789");
                }
                payload.extend_from_slice(b"0123");
                assert_eq!(payload.len(), 1024);

                let mut chk = new_chunk_with_capacity(&fts, 1);
                chk.append_string(0, &payload);
                let l = new_data_in_disk_by_rows_in_dir(&fts, dir.path(), encrypt);
                l.add(&chk).unwrap();

                let row = l
                    .get_row(RowPtr {
                        chk_idx: 0,
                        row_idx: 0,
                    })
                    .unwrap();
                assert_eq!(row.row().get_bytes(0), payload.as_slice());

                // Read all 1024B across file + cache.
                let mut data = vec![0u8; 1024];
                let n = l.read_data_at_for_test(&mut data, 8).unwrap();
                assert_eq!(n, 1024);
                assert_eq!(data, payload);

                // Read only from mem cache (offset 1020 -> 12 bytes remaining).
                let mut data = vec![0u8; 1024];
                let n = l.read_data_at_for_test(&mut data, 1020).unwrap();
                assert_eq!(n, 12);
                assert_eq!(&data[..12], &payload[1012..]);

                // Read partial data of mem cache (offset 1025 -> 7 bytes).
                let mut data = vec![0u8; 1024];
                let n = l.read_data_at_for_test(&mut data, 1025).unwrap();
                assert_eq!(n, 7);
                assert_eq!(&data[..7], &payload[1017..]);

                // Read spanning both file and mem cache (offset 1010 -> 22 bytes).
                let mut data = vec![0u8; 1024];
                let n = l.read_data_at_for_test(&mut data, 1010).unwrap();
                assert_eq!(n, 22);
                assert_eq!(&data[..22], &payload[1002..]);

                // Offset past EOF (1032 -> 0 bytes).
                let mut data = vec![0u8; 1024];
                let n = l.read_data_at_for_test(&mut data, 1032).unwrap();
                assert_eq!(n, 0);

                // Read final 1 byte from mem cache (offset 1031 -> 1 byte).
                let mut data = vec![0u8; 1024];
                let n = l.read_data_at_for_test(&mut data, 1031).unwrap();
                assert_eq!(n, 1);
                assert_eq!(data[0], payload[1023]);

                // Small 10-byte read satisfied strictly from file.
                let mut data = vec![0u8; 10];
                let n = l.read_data_at_for_test(&mut data, 1010).unwrap();
                assert_eq!(n, 10);
                assert_eq!(&data[..], &payload[1002..1012]);

                l.close().unwrap();
            }

            // 2. Small payload completely buffered in writer cache (0 bytes flushed to disk).
            {
                let dir = tempfile::tempdir().unwrap();
                let payload = b"0123456789";
                let mut chk = new_chunk_with_capacity(&fts, 1);
                chk.append_string(0, payload);
                let l = new_data_in_disk_by_rows_in_dir(&fts, dir.path(), encrypt);
                l.add(&chk).unwrap();

                let row = l
                    .get_row(RowPtr {
                        chk_idx: 0,
                        row_idx: 0,
                    })
                    .unwrap();
                assert_eq!(row.row().get_bytes(0), payload);

                let mut data = vec![0u8; 1024];
                let n = l.read_data_at_for_test(&mut data, 8).unwrap();
                assert_eq!(n, payload.len());
                assert_eq!(&data[..n], payload);
                l.close().unwrap();
            }
        }
    }

    #[test]
    fn zero_column_virtual_rows_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let fts: Vec<FieldType> = Vec::new();
        let l = new_data_in_disk_by_rows_in_dir(&fts, dir.path(), false);
        let mut chk = new_chunk(&fts, 0, 1024);
        chk.set_num_virtual_rows(5);
        l.add(&chk).unwrap();
        assert_eq!(l.len(), 5);
        assert_eq!(l.num_chunks(), 1);
        assert_eq!(l.num_rows_of_chunk(0), 5);
        let got_chk = l.get_chunk(0).unwrap();
        assert_eq!(got_chk.num_rows(), 5);
        let row = l
            .get_row(RowPtr {
                chk_idx: 0,
                row_idx: 3,
            })
            .unwrap();
        assert_eq!(row.row().idx(), 0);
        l.close().unwrap();
    }

    #[test]
    fn corruption_detected_in_data_and_offset_files() {
        let fts = all_field_types();
        for encrypt in [false, true] {
            for corrupt_offset in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let l = new_data_in_disk_by_rows_in_dir(&fts, dir.path(), encrypt);
                // 200 rows ensures offsetFile (1600B) and dataFile (>10KB) both flush >= 1 block.
                let chk = build_mixed_chunk(&fts, 5, 200);
                l.add(&chk).unwrap();
                l.flush_files_for_test().unwrap();

                let (data_path, offset_path) = l.file_paths();
                let target = if corrupt_offset {
                    offset_path.unwrap()
                } else {
                    data_path.unwrap()
                };

                let mut f = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&target)
                    .unwrap();
                let mut b = [0u8; 1];
                f.seek(SeekFrom::Start(24)).unwrap();
                f.read_exact(&mut b).unwrap();
                b[0] ^= 0x01;
                f.seek(SeekFrom::Start(24)).unwrap();
                f.write_all(&b).unwrap();
                f.sync_all().unwrap();

                let err = l
                    .get_row(RowPtr {
                        chk_idx: 0,
                        row_idx: 1,
                    })
                    .unwrap_err();
                assert!(
                    err.to_string().contains("error checksum"),
                    "encrypt={encrypt} corrupt_offset={corrupt_offset}: expected 'error checksum', got: {err}"
                );
                l.close().unwrap();
                assert_eq!(l.get_disk_tracker().bytes_consumed(), 0);
                assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
            }
        }
    }

    #[test]
    fn disk_quota_exceed_and_drop_cleanup() {
        struct QuotaErrAction {
            base: BaseOOMAction,
        }
        impl ActionOnExceed for QuotaErrAction {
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
                0
            }
            fn set_finished(&self) {
                self.base.set_finished();
            }
            fn is_finished(&self) -> bool {
                self.base.is_finished()
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let fts = vec![new_field_type(TypeLonglong), new_field_type(TypeVarchar)];
        let parent = new_mem_tracker(1, 512);
        parent.set_action_on_exceed(Some(Arc::new(QuotaErrAction {
            base: BaseOOMAction::default(),
        })));

        let (data_path, offset_path) = {
            let l = new_data_in_disk_by_rows_in_dir(&fts, dir.path(), false);
            l.get_disk_tracker().attach_to(&parent).unwrap();

            let mut small = new_chunk(&fts, 4, 4);
            for i in 0..4 {
                small.append_int64(0, i);
                small.append_string(1, b"ok");
            }
            l.add(&small).unwrap();
            assert_eq!(l.num_chunks(), 1);
            assert_eq!(l.len(), 4);
            assert!(parent.bytes_consumed() > 0);
            let paths = l.file_paths();

            let mut big = new_chunk(&fts, 64, 64);
            for i in 0..64 {
                big.append_int64(0, i);
                big.append_string(1, b"0123456789abcdef0123456789abcdef");
            }
            let err = l.add(&big).unwrap_err();
            assert!(
                err.to_string()
                    .contains("Out Of Quota For Local Temporary Space!"),
                "unexpected quota error: {err}"
            );
            // Failed add must not advance chunk/row metadata.
            assert_eq!(l.num_chunks(), 1);
            assert_eq!(l.len(), 4);
            assert!(parent.bytes_consumed() <= 512);
            (paths.0.unwrap(), paths.1.unwrap())
            // Drop without explicit close() must unlink both temp files and zero trackers.
        };

        assert!(!data_path.exists(), "Drop must delete dataFile");
        assert!(!offset_path.exists(), "Drop must delete offsetFile");
        assert_eq!(parent.bytes_consumed(), 0);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn add_after_close_errors_and_creates_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let fts = vec![new_field_type(TypeLonglong)];
        let l = new_data_in_disk_by_rows_in_dir(&fts, dir.path(), false);

        let mut chk = new_chunk(&fts, 2, 2);
        chk.append_int64(0, 1);
        chk.append_int64(0, 2);

        l.add(&chk).unwrap();
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
        l.close().unwrap();
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);

        let err = l.add(&chk).unwrap_err();
        assert!(
            err.to_string().contains("closed"),
            "expected closed error, got: {err}"
        );
        assert_eq!(
            fs::read_dir(dir.path()).unwrap().count(),
            0,
            "add() after close() must not create new spill files"
        );
    }
}
