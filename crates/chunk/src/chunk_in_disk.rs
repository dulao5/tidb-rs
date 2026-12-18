//! go-file: pkg/util/chunk/chunk_in_disk.go
//!
//! Temporary disk container for spilled chunks (block D01.10, Part 2 / `SP2`).
//!
//! Stores chunks sequentially in a single [`SpillFile`] (`#609 B2`: 1024B CRC-32 checksum blocks,
//! optional AES-128-CTR encryption, mode `0600` RAII temporary file, `DiskTracker` quota
//! enforcement, and a single authoritative `off_write` logical byte counter). Wire layout matches
//! Go TiDB v8.5.8 64-bit little-endian format using safe integer conversions (0 `unsafe`).

// Go identifier for the exported path prefix constant (M-GONAME).
#![allow(non_upper_case_globals)]

use std::borrow::Borrow;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::Mutex;
use tidb_base::{Error, errors};
use tidb_memory::disk;
use tidb_memory::tracker::{LabelForChunkDataInDiskByChunks, Tracker, new_tracker};
use tidb_parser::types::FieldType;

use crate::ColArc;
use crate::chunk::{Chunk, new_empty_chunk};
use crate::chunk_util::SpillFile;
use crate::goslice::GoSlice;

const BYTE_LEN: usize = 1;
const INT_LEN: usize = 8;
const INT64_LEN: usize = 8;

const CHK_FIXED_SIZE: usize = INT_LEN * 4;
const COL_META_SIZE: usize = INT64_LEN * 4;

/// DefaultChunkDataInDiskByChunksPath gives the file name prefix.
pub const DefaultChunkDataInDiskByChunksPath: &str = "defaultChunkDataInDiskByChunksPath";

struct DataInDiskInner {
    offset_of_each_chunk: Vec<i64>,
    total_data_size: i64,
    total_row_num: i64,
    data_file: Option<SpillFile>,
    /// Reusable scratch buffer for chunk serialization and deserialization.
    buf: Vec<u8>,
}

impl std::fmt::Debug for DataInDiskInner {
    // glue: manual Debug since SpillFile does not derive Debug
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DataInDiskInner")
            .field("num_chunks", &self.offset_of_each_chunk.len())
            .field("total_data_size", &self.total_data_size)
            .field("total_row_num", &self.total_row_num)
            .field("has_file", &self.data_file.is_some())
            .finish()
    }
}

/// DataInDiskByChunks represents some data stored in temporary disk.
/// They can only be restored by chunks.
#[derive(Debug)]
pub struct DataInDiskByChunks {
    field_types: Vec<FieldType>,
    disk_tracker: Arc<Tracker>,
    file_name_prefix_for_test: String,
    /// Optional isolated temp-dir / encryption overrides for unit tests so parallel tests do not
    /// race on process-wide global config. `None` in production.
    temp_dir_override: Option<PathBuf>,
    encrypt_override: Option<bool>,
    /// Set by `close()` / `mark_closed()` so late or concurrent `add()` calls fail immediately
    /// under `inner.lock()` instead of lazily opening a brand-new spill file after close.
    closed: AtomicBool,
    inner: Mutex<DataInDiskInner>,
}

/// NewDataInDiskByChunks creates a new DataInDiskByChunks with field types.
// go: NewDataInDiskByChunks L1
pub fn new_data_in_disk_by_chunks<F: Borrow<FieldType>>(
    field_types: &[F],
    file_name_prefix_for_test: String,
) -> DataInDiskByChunks {
    DataInDiskByChunks {
        field_types: field_types.iter().map(|ft| ft.borrow().clone()).collect(),
        // TODO: set the quota of disk usage.
        disk_tracker: new_tracker(LabelForChunkDataInDiskByChunks, -1),
        file_name_prefix_for_test,
        temp_dir_override: None,
        encrypt_override: None,
        closed: AtomicBool::new(false),
        inner: Mutex::new(DataInDiskInner {
            offset_of_each_chunk: Vec::new(),
            total_data_size: 0,
            total_row_num: 0,
            data_file: None,
            buf: Vec::with_capacity(4096),
        }),
    }
}

/// Creates a [`DataInDiskByChunks`] targeting an explicit directory and encryption mode without
/// touching process-wide global configuration (used by isolated unit and integration tests).
// glue: isolated constructor for parallel tests
pub fn new_data_in_disk_by_chunks_in_dir<F: Borrow<FieldType>>(
    field_types: &[F],
    file_name_prefix_for_test: String,
    dir: &Path,
    encrypt: bool,
) -> DataInDiskByChunks {
    let mut d = new_data_in_disk_by_chunks(field_types, file_name_prefix_for_test);
    d.temp_dir_override = Some(dir.to_path_buf());
    d.encrypt_override = Some(encrypt);
    d
}

/// injectChunkInDiskRandomError: the failpoint `ChunkInDiskError` is not ported (no failpoints),
/// so no random error is injected.
// go: injectChunkInDiskRandomError L2 (failpoint ChunkInDiskError not ported: no failpoints)
fn inject_chunk_in_disk_random_error() -> Result<(), Error> {
    Ok(())
}

// glue: checked little-endian i64 decode
#[inline]
fn read_i64_le(buf: &[u8], pos: &mut usize) -> Result<i64, Error> {
    let end = pos
        .checked_add(INT64_LEN)
        .ok_or_else(|| errors::new("corrupted spilled chunk: offset overflow"))?;
    if end > buf.len() {
        return Err(errors::new("corrupted spilled chunk: unexpected EOF"));
    }
    let val = i64::from_le_bytes(
        buf[*pos..end]
            .try_into()
            .expect("slice length checked to be 8"),
    );
    *pos = end;
    Ok(val)
}

// glue: checked non-negative little-endian usize decode
#[inline]
fn read_nonneg_usize(buf: &[u8], pos: &mut usize) -> Result<usize, Error> {
    let v = read_i64_le(buf, pos)?;
    usize::try_from(v)
        .map_err(|_| errors::new(format!("corrupted spilled chunk: negative length {v}")))
}

impl DataInDiskInner {
    // go: DataInDiskByChunks.getChunkSize L1
    fn get_chunk_size(&self, chk_idx: usize) -> i64 {
        let total_chunk_num = self.offset_of_each_chunk.len();
        if chk_idx == total_chunk_num - 1 {
            return self.total_data_size - self.offset_of_each_chunk[chk_idx];
        }
        self.offset_of_each_chunk[chk_idx + 1] - self.offset_of_each_chunk[chk_idx]
    }

    // go: DataInDiskByChunks.readFromFisk L2 (uses SpillFile::get_section_reader + bounds check on chk_idx)
    fn read_from_fisk(&mut self, chk_idx: usize) -> Result<(), Error> {
        inject_chunk_in_disk_random_error()?;

        if chk_idx >= self.offset_of_each_chunk.len() {
            return Err(errors::new(format!(
                "chunk index {chk_idx} out of range (num_chunks={})",
                self.offset_of_each_chunk.len()
            )));
        }

        let offset = self.offset_of_each_chunk[chk_idx];
        let chk_size_i64 = self.get_chunk_size(chk_idx);
        let chk_size = usize::try_from(chk_size_i64)
            .map_err(|_| errors::new("Fail to restore the spilled chunk"))?;

        let data_file = self
            .data_file
            .as_ref()
            .ok_or_else(|| errors::new("Fail to restore the spilled chunk"))?;
        let mut reader = data_file.get_section_reader(offset)?;

        self.buf.resize(chk_size, 0);
        if let Err(err) = reader.read_exact(&mut self.buf) {
            return Err(Error::plain(err.to_string()));
        }
        Ok(())
    }

    // go: DataInDiskByChunks.serializeColMeta L2 (safe little-endian to_le_bytes instead of unsafe.Pointer)
    fn serialize_col_meta(
        &mut self,
        length: i64,
        null_map_size: i64,
        data_size: i64,
        offset_size: i64,
    ) {
        self.buf.extend_from_slice(&length.to_le_bytes());
        self.buf.extend_from_slice(&null_map_size.to_le_bytes());
        self.buf.extend_from_slice(&data_size.to_le_bytes());
        self.buf.extend_from_slice(&offset_size.to_le_bytes());
    }

    // go: DataInDiskByChunks.serializeOffset L2 (safe little-endian to_le_bytes instead of unsafe.Pointer)
    fn serialize_offset(&mut self, offsets: &GoSlice<8>) {
        for i in 0..offsets.len() {
            self.buf.extend_from_slice(&offsets.i64_at(i).to_le_bytes());
        }
    }

    // go: DataInDiskByChunks.serializeChunkData L2 (safe little-endian to_le_bytes instead of unsafe.Pointer)
    fn serialize_chunk_data(&mut self, chk: &Chunk, sel_size: i64) {
        self.buf
            .extend_from_slice(&(chk.num_virtual_rows as i64).to_le_bytes());
        self.buf
            .extend_from_slice(&(chk.capacity as i64).to_le_bytes());
        self.buf
            .extend_from_slice(&(chk.required_rows as i64).to_le_bytes());
        self.buf.extend_from_slice(&sel_size.to_le_bytes());

        if let Some(sel) = &chk.sel {
            for &idx in sel {
                self.buf.extend_from_slice(&(idx as i64).to_le_bytes());
            }
        }
    }

    // go: DataInDiskByChunks.serializeColumns L1
    fn serialize_columns(&mut self, chk: &Chunk) {
        for col in chk.cols() {
            let null_map_size = (col.null_bitmap.len() * BYTE_LEN) as i64;
            let data_size = (col.data.len() * BYTE_LEN) as i64;
            let offset_size = (col.offsets.len() * INT64_LEN) as i64;
            self.serialize_col_meta(col.length as i64, null_map_size, data_size, offset_size);

            self.buf.extend_from_slice(col.null_bitmap.bytes());
            self.buf.extend_from_slice(col.data.bytes());
            self.serialize_offset(&col.offsets);
        }
    }

    /// Serialized format of a chunk (64-bit little-endian, byte-aligned with Go v8.5.8):
    /// ```text
    /// chunk   data: | numVirtualRows | capacity | requiredRows | selSize | sel... |
    /// column1 data: | length | nullMapSize | dataSize | offsetSize | nullBitmap... | data... | offsets... |
    /// ...
    /// columnN data: | length | nullMapSize | dataSize | offsetSize | nullBitmap... | data... | offsets... |
    /// ```
    // go: DataInDiskByChunks.serializeDataToBuf L1
    fn serialize_data_to_buf(&mut self, chk: &Chunk) -> i64 {
        let sel_len = chk.sel.as_ref().map_or(0, Vec::len);
        let sel_size = sel_len * INT_LEN;
        let mut total_bytes = CHK_FIXED_SIZE + sel_size;
        for col in chk.cols() {
            let null_map_size = col.null_bitmap.len() * BYTE_LEN;
            let data_size = col.data.len() * BYTE_LEN;
            let offset_size = col.offsets.len() * INT64_LEN;
            total_bytes += COL_META_SIZE + null_map_size + data_size + offset_size;
        }

        self.buf.clear();
        if self.buf.capacity() < total_bytes {
            self.buf.reserve(total_bytes);
        }

        self.serialize_chunk_data(chk, sel_size as i64);
        self.serialize_columns(chk);
        debug_assert_eq!(self.buf.len(), total_bytes);
        total_bytes as i64
    }

    // go: DataInDiskByChunks.deserializeColMeta L2 (safe little-endian from_le_bytes instead of unsafe.Pointer)
    fn deserialize_col_meta(&self, pos: &mut usize) -> Result<(usize, usize, usize, usize), Error> {
        let length = read_nonneg_usize(&self.buf, pos)?;
        let null_map_size = read_nonneg_usize(&self.buf, pos)?;
        let data_size = read_nonneg_usize(&self.buf, pos)?;
        let offset_size = read_nonneg_usize(&self.buf, pos)?;
        Ok((length, null_map_size, data_size, offset_size))
    }

    // go: DataInDiskByChunks.deserializeSel L2 (safe little-endian from_le_bytes instead of unsafe.Pointer)
    fn deserialize_sel(
        &self,
        chk: &mut Chunk,
        pos: &mut usize,
        sel_size: usize,
    ) -> Result<(), Error> {
        if !sel_size.is_multiple_of(INT_LEN) {
            return Err(errors::new(format!(
                "corrupted spilled chunk: selSize {sel_size} not aligned to {INT_LEN}"
            )));
        }
        let sel_len = sel_size / INT_LEN;
        let sel = chk.sel.get_or_insert_with(|| Vec::with_capacity(sel_len));
        sel.clear();
        if sel.capacity() < sel_len {
            sel.reserve(sel_len);
        }
        for _ in 0..sel_len {
            sel.push(read_nonneg_usize(&self.buf, pos)?);
        }
        Ok(())
    }

    // go: DataInDiskByChunks.deserializeChunkData L2 (safe little-endian from_le_bytes instead of unsafe.Pointer; clears stale sel when sel_size == 0 unlike Go)
    fn deserialize_chunk_data(&self, chk: &mut Chunk, pos: &mut usize) -> Result<(), Error> {
        chk.num_virtual_rows = read_nonneg_usize(&self.buf, pos)?;
        chk.capacity = read_nonneg_usize(&self.buf, pos)?;
        chk.required_rows = read_nonneg_usize(&self.buf, pos)?;
        let sel_size = read_nonneg_usize(&self.buf, pos)?;
        if sel_size != 0 {
            self.deserialize_sel(chk, pos, sel_size)?;
        } else {
            // Intentional divergence from Go: when reusing a destination chunk (`FillChunk`), Go
            // leaves any prior `chk.sel` untouched when `selSize == 0`, which can silently retain
            // a stale selection vector from an earlier chunk. Clearing `chk.sel` ensures the
            // restored chunk faithfully matches the spilled state.
            chk.sel = None;
        }
        Ok(())
    }

    // go: DataInDiskByChunks.deserializeOffsets L2 (safe little-endian from_le_bytes instead of unsafe.Pointer)
    fn deserialize_offsets(&self, dst: &mut GoSlice<8>, pos: &mut usize) -> Result<(), Error> {
        let offset_num = dst.len();
        for i in 0..offset_num {
            let v = read_i64_le(&self.buf, pos)?;
            dst.set_i64(i, v);
        }
        Ok(())
    }

    // go: DataInDiskByChunks.deserializeColumns L2 (GoSlice capacity reuse + safe little-endian decode)
    fn deserialize_columns(&self, chk: &mut Chunk, pos: &mut usize) -> Result<(), Error> {
        for col_arc in chk.cols_mut() {
            let col = ColArc::make_mut(col_arc);
            let (length, null_map_size, data_size, offset_size) = self.deserialize_col_meta(pos)?;
            if !offset_size.is_multiple_of(INT64_LEN) {
                return Err(errors::new(format!(
                    "corrupted spilled chunk: offsetSize {offset_size} not aligned to {INT64_LEN}"
                )));
            }
            let total_col_bytes = null_map_size
                .checked_add(data_size)
                .and_then(|v| v.checked_add(offset_size))
                .ok_or_else(|| errors::new("corrupted spilled chunk: column size overflow"))?;
            let col_end = pos
                .checked_add(total_col_bytes)
                .ok_or_else(|| errors::new("corrupted spilled chunk: column end overflow"))?;
            if col_end > self.buf.len() {
                return Err(errors::new(
                    "corrupted spilled chunk: truncated column data",
                ));
            }

            if col.null_bitmap.cap() < null_map_size {
                col.null_bitmap = GoSlice::make(null_map_size, null_map_size, col.alloc.clone());
            } else {
                col.null_bitmap.reslice(null_map_size);
            }
            if col.data.cap() < data_size {
                col.data = GoSlice::make(data_size, data_size, col.alloc.clone());
            } else {
                col.data.reslice(data_size);
            }
            let offsets_len = offset_size / INT64_LEN;
            if col.offsets.cap() < offsets_len {
                col.offsets = GoSlice::make(offsets_len, offsets_len, col.alloc.clone());
            } else {
                col.offsets.reslice(offsets_len);
            }

            col.length = length;
            col.null_bitmap
                .bytes_mut()
                .copy_from_slice(&self.buf[*pos..*pos + null_map_size]);
            *pos += null_map_size;
            col.data
                .bytes_mut()
                .copy_from_slice(&self.buf[*pos..*pos + data_size]);
            *pos += data_size;
            self.deserialize_offsets(&mut col.offsets, pos)?;
        }
        Ok(())
    }

    // go: DataInDiskByChunks.deserializeDataToChunk L1
    fn deserialize_data_to_chunk(&self, chk: &mut Chunk) -> Result<(), Error> {
        let mut pos = 0usize;
        self.deserialize_chunk_data(chk, &mut pos)?;
        self.deserialize_columns(chk, &mut pos)?;
        Ok(())
    }
}

impl DataInDiskByChunks {
    // go: DataInDiskByChunks.initDiskFile L2 (uses SpillFile::init_with_file_name with DiskTracker accounting)
    fn init_disk_file(&self, inner: &mut DataInDiskInner) -> Result<(), Error> {
        let file_name = format!(
            "{}{}{}",
            self.file_name_prefix_for_test,
            DefaultChunkDataInDiskByChunksPath,
            self.disk_tracker.label(),
        );
        let file = match (&self.temp_dir_override, self.encrypt_override) {
            (Some(dir), Some(encrypt)) => SpillFile::create_in(
                dir,
                &file_name,
                encrypt,
                Some(Arc::clone(&self.disk_tracker)),
            )?,
            _ => {
                disk::check_and_init_temp_dir()?;
                SpillFile::init_with_file_name(&file_name, Some(Arc::clone(&self.disk_tracker)))?
            }
        };
        inner.data_file = Some(file);
        Ok(())
    }

    /// GetDiskTracker returns the disk tracker of this container.
    // go: DataInDiskByChunks.GetDiskTracker L1
    pub fn get_disk_tracker(&self) -> &Arc<Tracker> {
        &self.disk_tracker
    }

    /// Add adds a chunk to the DataInDiskByChunks. Caller must make sure the input chk has the
    /// same field types.
    // go: DataInDiskByChunks.Add L2 (SpillFile::write_bytes maintains single logical_len and DiskTracker accounting)
    pub fn add(&self, chk: &Chunk) -> Result<(), Error> {
        inject_chunk_in_disk_random_error()?;

        if chk.num_rows() == 0 {
            return Err(errors::new(
                "Chunk spilled to disk should have at least 1 row",
            ));
        }

        let mut inner = self.inner.lock();
        if self.closed.load(Ordering::SeqCst) {
            return Err(errors::new("DataInDiskByChunks is closed"));
        }
        if inner.data_file.is_none() {
            self.init_disk_file(&mut inner)?;
        }

        let serialized_bytes_num = inner.serialize_data_to_buf(chk);

        let write_num = {
            let DataInDiskInner { data_file, buf, .. } = &mut *inner;
            let file = data_file
                .as_mut()
                .expect("init_disk_file populated data_file");
            file.write_bytes(buf)?
        };
        if write_num as i64 != serialized_bytes_num {
            return Err(errors::new("Some data fail to be spilled to disk"));
        }

        let chunk_offset = inner.total_data_size;
        inner.offset_of_each_chunk.push(chunk_offset);
        inner.total_data_size += serialized_bytes_num;
        inner.total_row_num += chk.num_rows() as i64;
        // Note: SpillFile::write_bytes already updated its single logical_len (off_write) and
        // accounted serialized_bytes_num in self.disk_tracker (D01.10 §6.1 item 3).
        Ok(())
    }

    /// GetChunk gets a Chunk from the DataInDiskByChunks by chkIdx.
    // go: DataInDiskByChunks.GetChunk L1
    pub fn get_chunk(&self, chk_idx: usize) -> Result<Chunk, Error> {
        let mut inner = self.inner.lock();
        inner.read_from_fisk(chk_idx)?;

        let mut chk = new_empty_chunk(&self.field_types);
        inner.deserialize_data_to_chunk(&mut chk)?;
        Ok(chk)
    }

    /// FillChunk fills a Chunk from the DataInDiskByChunks by srcChkIdx.
    // go: DataInDiskByChunks.FillChunk L1
    pub fn fill_chunk(&self, src_chk_idx: usize, dest_chk: &mut Chunk) -> Result<(), Error> {
        if dest_chk.cols().len() != self.field_types.len() {
            return Err(errors::new(format!(
                "FillChunk column count mismatch: dest has {}, expected {}",
                dest_chk.cols().len(),
                self.field_types.len()
            )));
        }
        let mut inner = self.inner.lock();
        inner.read_from_fisk(src_chk_idx)?;

        inner.deserialize_data_to_chunk(dest_chk)?;
        Ok(())
    }

    /// Marks the container closed without acquiring the I/O mutex (safe from async `Drop`).
    /// Any queued or future `add()` call will observe the flag under `inner.lock()` and fail
    /// without opening a new spill file; the last `Arc` drop unlinks any already-open `SpillFile`.
    // glue: non-blocking close signal for Drop when a background spill task may still hold Arc
    pub fn mark_closed(&self) {
        self.closed.store(true, Ordering::SeqCst);
    }

    /// Close releases the disk resource.
    // go: DataInDiskByChunks.Close L2 (delegates fd close, unlink, and DiskTracker release to SpillFile RAII; sets closed flag to reject late adds)
    pub fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        let mut inner = self.inner.lock();
        if let Some(mut file) = inner.data_file.take() {
            let _ = file.close();
        }
        let consumed = self.disk_tracker.bytes_consumed();
        if consumed != 0 {
            let _ = self.disk_tracker.consume(-consumed);
        }
    }

    /// NumRows returns total spilled row number.
    // go: DataInDiskByChunks.NumRows L1
    pub fn num_rows(&self) -> i64 {
        self.inner.lock().total_row_num
    }

    /// NumChunks returns total spilled chunk number.
    // go: DataInDiskByChunks.NumChunks L1
    pub fn num_chunks(&self) -> usize {
        self.inner.lock().offset_of_each_chunk.len()
    }

    /// Returns the underlying temporary spill file path if initialized and open (for tests).
    // glue: test/diagnostic accessor for backing spill file path
    #[cfg(test)]
    pub(crate) fn file_path(&self) -> Option<PathBuf> {
        self.inner
            .lock()
            .data_file
            .as_ref()
            .and_then(|f| f.path().map(Path::to_path_buf))
    }

    /// Flushes buffered checksum/encryption blocks to disk (for corruption tests).
    // glue: test helper to flush blocks to OS file before corrupting on-disk bytes
    #[cfg(test)]
    pub(crate) fn flush_file_for_test(&self) -> Result<(), Error> {
        let mut inner = self.inner.lock();
        if let Some(file) = inner.data_file.as_mut() {
            file.flush_file()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::fs::{self, OpenOptions};
    use std::io::{Seek as _, SeekFrom, Write as _};

    use tidb_base::mysql::{
        TypeDatetime, TypeDouble, TypeDuration, TypeEnum, TypeFloat, TypeJSON, TypeLonglong,
        TypeNewDecimal, TypeSet, TypeTiDBVectorFloat32, TypeVarchar,
    };
    use tidb_memory::action::ActionOnExceed;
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

    fn build_rich_chunk(fts: &[FieldType], seed: i64, rows: usize) -> Chunk {
        let mut chk = new_chunk(fts, rows, rows.max(1));
        for r in 0..rows {
            let v = seed * 1000 + r as i64;
            if r % 5 == 0 {
                for c in 0..fts.len() {
                    chk.append_null(c);
                }
                continue;
            }
            chk.append_int64(0, v);
            chk.append_float32(1, (v as f32) * 0.5);
            chk.append_float64(2, (v as f64) * 1.25);
            let mut dec = MyDecimal::default();
            dec.from_int(v * 100 + 7);
            chk.append_my_decimal(3, &dec);
            let (core, ok) = from_date_checked(
                2026,
                12,
                ((r % 28) + 1) as isize,
                (r % 24) as isize,
                (r % 60) as isize,
                (r % 60) as isize,
                (r as isize) * 10,
            );
            assert!(ok, "valid datetime");
            chk.append_time(4, new_time(core, TypeDatetime, 6));
            chk.append_duration(
                5,
                Duration {
                    duration: (v % 86400) * 1_000_000_000,
                    fsp: 0,
                },
            );
            let s = format!("row-{seed}-{r}-{}", "x".repeat((r * 13) % 97));
            chk.append_string(6, s.as_bytes());
            let bj =
                parse_binary_json_from_string(format!("{{\"k\":{v},\"s\":\"v{r}\"}}").as_bytes())
                    .expect("valid json");
            chk.append_json(7, &bj);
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
                format!("[{},{},-1.5]", v as f32, (r as f32) + 0.25).as_bytes(),
            )
            .expect("valid vector");
            chk.append_vector_float32(10, &vec);
        }
        chk
    }

    fn assert_chunks_equal(fts: &[FieldType], got: &Chunk, want: &Chunk) {
        assert_eq!(got.capacity(), want.capacity());
        assert_eq!(got.required_rows(), want.required_rows());
        assert_eq!(got.num_virtual_rows, want.num_virtual_rows);
        assert_eq!(got.sel(), want.sel());
        assert_eq!(got.num_rows(), want.num_rows());
        for i in 0..want.num_rows() {
            let gr = got.get_row(i);
            let wr = want.get_row(i);
            for (c, ft) in fts.iter().enumerate() {
                assert_eq!(
                    gr.is_null(c),
                    wr.is_null(c),
                    "null mismatch at row {i} col {c}"
                );
                if wr.is_null(c) {
                    continue;
                }
                assert_eq!(
                    gr.get_raw(c),
                    wr.get_raw(c),
                    "raw bytes mismatch at row {i} col {c} (tp={})",
                    ft.get_type()
                );
                assert_eq!(
                    gr.get_datum(c, ft).to_string().unwrap(),
                    wr.get_datum(c, ft).to_string().unwrap(),
                    "datum string mismatch at row {i} col {c}"
                );
            }
        }
    }

    #[test]
    fn empty_container_and_zero_row_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let ft = new_field_type(TypeLonglong);
        let d =
            new_data_in_disk_by_chunks_in_dir(&[&ft], "test_empty".to_string(), dir.path(), false);
        assert_eq!(d.num_chunks(), 0);
        assert_eq!(d.num_rows(), 0);
        assert_eq!(
            d.get_disk_tracker().label(),
            LabelForChunkDataInDiskByChunks
        );
        assert_eq!(d.get_disk_tracker().bytes_consumed(), 0);

        let empty_chk = new_chunk(&[&ft], 1, 1);
        let err = d.add(&empty_chk).unwrap_err();
        assert!(
            err.to_string()
                .contains("Chunk spilled to disk should have at least 1 row"),
            "unexpected error: {err}"
        );
        assert_eq!(d.num_chunks(), 0);
        assert!(
            d.file_path().is_none(),
            "no file should be created on 0-row add"
        );
        assert!(d.get_chunk(0).is_err());

        d.close();
        assert_eq!(d.get_disk_tracker().bytes_consumed(), 0);
    }

    #[test]
    fn roundtrip_all_types_sel_plain_and_encrypted() {
        let fts = all_field_types();
        for encrypt in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let d = new_data_in_disk_by_chunks_in_dir(
                &fts,
                format!("rich_{encrypt}_"),
                dir.path(),
                encrypt,
            );

            let mut expected = Vec::new();
            // Chunk 0: small chunk (< 1020B unflushed tail test) with no sel.
            expected.push(build_rich_chunk(&fts, 1, 3));
            // Chunk 1: full sel (is_full_chk == true pattern used by HashAgg).
            let mut c1 = build_rich_chunk(&fts, 2, 32);
            c1.set_sel(Some((0..32).collect()));
            expected.push(c1);
            // Chunk 2: sparse sel (every 3rd row) + custom aux metadata.
            let mut c2 = build_rich_chunk(&fts, 3, 45);
            c2.capacity = 77;
            c2.required_rows = 55;
            c2.num_virtual_rows = 19;
            c2.set_sel(Some((0..45).step_by(3).collect()));
            expected.push(c2);
            // Chunk 3: large chunk spanning many 1024B checksum/AES blocks.
            expected.push(build_rich_chunk(&fts, 4, 250));

            let mut total_rows = 0i64;
            for (idx, chk) in expected.iter().enumerate() {
                d.add(chk).unwrap();
                total_rows += chk.num_rows() as i64;
                assert_eq!(d.num_chunks(), idx + 1);
                assert_eq!(d.num_rows(), total_rows);

                // Interleaved read right after Add (including while data is still in writer tail
                // cache before hitting 1020B).
                let immediate = d.get_chunk(idx).unwrap();
                assert_chunks_equal(&fts, &immediate, chk);
            }
            assert!(d.get_disk_tracker().bytes_consumed() > 0);
            let file_path = d.file_path().expect("file created");
            assert!(file_path.exists());

            // Verify GetChunk and FillChunk (reusing a single destination Chunk across all chunks,
            // including transitions from Some(sel) -> None).
            let mut dest = new_empty_chunk(&fts);
            for (idx, want) in expected.iter().enumerate() {
                let got = d.get_chunk(idx).unwrap();
                assert_chunks_equal(&fts, &got, want);

                dest.reset();
                d.fill_chunk(idx, &mut dest).unwrap();
                assert_chunks_equal(&fts, &dest, want);
            }

            // If encrypted, flush and verify a long plaintext sentinel is not visible on disk.
            if encrypt {
                let mut sentinel_chk = new_chunk(&fts, 4, 4);
                let marker = "SUPER_SECRET_PLAINTEXT_SENTINEL_D0110_SP2_MARKER";
                for _ in 0..4 {
                    for c in 0..fts.len() {
                        if c == 6 {
                            sentinel_chk.append_string(6, marker.as_bytes());
                        } else {
                            sentinel_chk.append_null(c);
                        }
                    }
                }
                d.add(&sentinel_chk).unwrap();
                d.flush_file_for_test().unwrap();
                let raw = fs::read(&file_path).unwrap();
                assert!(
                    !raw.windows(marker.len()).any(|w| w == marker.as_bytes()),
                    "encrypted spill file leaked plaintext marker"
                );
            }

            d.close();
            assert!(
                !file_path.exists(),
                "close must delete temporary spill file"
            );
            assert_eq!(d.get_disk_tracker().bytes_consumed(), 0);
            assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
        }
    }

    #[test]
    fn zero_column_virtual_rows_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let fts: Vec<FieldType> = Vec::new();
        let d = new_data_in_disk_by_chunks_in_dir(&fts, "virt_".to_string(), dir.path(), false);
        let mut chk = new_chunk(&fts, 0, 1024);
        chk.set_num_virtual_rows(42);
        d.add(&chk).unwrap();
        assert_eq!(d.num_chunks(), 1);
        assert_eq!(d.num_rows(), 42);
        let got = d.get_chunk(0).unwrap();
        assert_eq!(got.num_rows(), 42);
        assert_eq!(got.num_virtual_rows, 42);
        assert_eq!(got.required_rows(), 1024);
        d.close();
    }

    #[test]
    fn corruption_detected_with_checksum_error() {
        let fts = all_field_types();
        for encrypt in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let d = new_data_in_disk_by_chunks_in_dir(
                &fts,
                format!("corrupt_{encrypt}_"),
                dir.path(),
                encrypt,
            );
            // Write enough data so at least one full 1024B block is flushed to OS file.
            let chk = build_rich_chunk(&fts, 9, 128);
            d.add(&chk).unwrap();
            d.flush_file_for_test().unwrap();
            let path = d.file_path().expect("file path");

            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap();
            let mut b = [0u8; 1];
            f.seek(SeekFrom::Start(20)).unwrap();
            f.read_exact(&mut b).unwrap();
            b[0] ^= 0x01;
            f.seek(SeekFrom::Start(20)).unwrap();
            f.write_all(&b).unwrap();
            f.sync_all().unwrap();

            let err = d.get_chunk(0).unwrap_err();
            assert!(
                err.to_string().contains("error checksum"),
                "encrypt={encrypt}: expected 'error checksum', got: {err}"
            );
            d.close();
            assert!(!path.exists());
            assert_eq!(d.get_disk_tracker().bytes_consumed(), 0);
        }
    }

    #[test]
    fn disk_quota_exceed_and_drop_cleanup() {
        struct QuotaErrAction {
            base: tidb_memory::action::BaseOOMAction,
        }
        impl ActionOnExceed for QuotaErrAction {
            fn action(&self, _t: &Arc<Tracker>) -> Result<(), Error> {
                Err(Error::plain("Out Of Quota For Local Temporary Space!"))
            }
            fn set_fallback(&self, a: Option<tidb_memory::action::ActionRef>) {
                self.base.set_fallback(a);
            }
            fn get_fallback(&self) -> Option<tidb_memory::action::ActionRef> {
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
            base: tidb_memory::action::BaseOOMAction::default(),
        })));

        let path = {
            let d =
                new_data_in_disk_by_chunks_in_dir(&fts, "quota_".to_string(), dir.path(), false);
            d.get_disk_tracker().attach_to(&parent).unwrap();

            let mut small = new_chunk(&fts, 4, 4);
            for i in 0..4 {
                small.append_int64(0, i);
                small.append_string(1, b"ok");
            }
            d.add(&small).unwrap();
            assert_eq!(d.num_chunks(), 1);
            assert!(parent.bytes_consumed() > 0);
            let p = d.file_path().expect("file created");

            let mut big = new_chunk(&fts, 100, 100);
            for i in 0..100 {
                big.append_int64(0, i);
                big.append_string(1, b"0123456789abcdef");
            }
            let err = d.add(&big).unwrap_err();
            assert!(
                err.to_string()
                    .contains("Out Of Quota For Local Temporary Space!"),
                "unexpected quota error: {err}"
            );
            // Failed add must not advance chunk/row counts or leak quota bytes.
            assert_eq!(d.num_chunks(), 1);
            assert_eq!(d.num_rows(), 4);
            assert!(parent.bytes_consumed() <= 512);
            p
            // Drop without explicit close() must unlink the file and zero trackers.
        };

        assert!(!path.exists(), "Drop must delete temp file");
        assert_eq!(parent.bytes_consumed(), 0);
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn add_after_close_errors_and_creates_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let fts = vec![new_field_type(TypeLonglong), new_field_type(TypeVarchar)];
        let mut chk = new_chunk(&fts, 4, 4);
        for i in 0..4 {
            chk.append_int64(0, i);
            chk.append_string(1, b"after-close");
        }

        // Case 1: close() before any add() must prevent late add() from creating a new file.
        let d1 = new_data_in_disk_by_chunks_in_dir(&fts, "closed1_".to_string(), dir.path(), false);
        d1.close();
        let err1 = d1.add(&chk).unwrap_err();
        assert!(
            err1.to_string().contains("closed"),
            "expected closed error, got: {err1}"
        );
        assert_eq!(d1.num_chunks(), 0);
        assert_eq!(d1.get_disk_tracker().bytes_consumed(), 0);
        assert_eq!(
            fs::read_dir(dir.path()).unwrap().count(),
            0,
            "add after close must not create a spill file"
        );

        // Case 2: close() after an add() deletes the file and rejects subsequent add().
        let d2 = new_data_in_disk_by_chunks_in_dir(&fts, "closed2_".to_string(), dir.path(), false);
        d2.add(&chk).unwrap();
        assert_eq!(d2.num_chunks(), 1);
        d2.close();
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
        assert_eq!(d2.get_disk_tracker().bytes_consumed(), 0);

        let err2 = d2.add(&chk).unwrap_err();
        assert!(
            err2.to_string().contains("closed"),
            "expected closed error after prior write, got: {err2}"
        );
        assert_eq!(d2.num_chunks(), 1);
        assert_eq!(d2.get_disk_tracker().bytes_consumed(), 0);
        assert_eq!(
            fs::read_dir(dir.path()).unwrap().count(),
            0,
            "add after close must not recreate a spill file"
        );
    }
}
