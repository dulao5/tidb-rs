//! go-file: pkg/server/internal/resultset/cursor.go
//!
//! Server-side cursor result sets (`TidbCursorResultSet` backed by an eager spillable
//! [`CursorRowContainer`] and [`TidbLazyCursorResultSet`] for detached lazy cursor fetch).

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use tidb_base::{Error, errors};
use tidb_chunk::chunk::{self, Chunk};
use tidb_chunk::codec::new_codec;
use tidb_chunk::row::Row;
use tidb_memory::action::{ActionOnExceed, ActionRef, BaseOOMAction, DefSpillPriority};
use tidb_memory::tracker::{LabelForRowContainer, Tracker, new_tracker};
use tidb_parser::types::FieldType;

use crate::column::Info;
use crate::driver::{self, QueryCtx};

static SPILL_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

// ---------------------------------------------------------------------------
// Eager spillable row container for server-side cursor fetch
// ---------------------------------------------------------------------------

struct SpilledCursorDisk {
    path: PathBuf,
    file: File,
    offsets: Vec<(u64, usize)>,
    write_pos: u64,
}

impl SpilledCursorDisk {
    // glue: create a private temporary file for spilled cursor chunks
    fn create() -> Result<Self, Error> {
        let dir = spill_temp_dir();
        let pid = std::process::id();
        let seq = SPILL_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = dir.join(format!("tidb-rs-cursor-spill-{pid}-{seq}.tmp"));
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|e| errors::new(format!("create cursor spill file failed: {e}")))?;
        Ok(Self {
            path,
            file,
            offsets: Vec::new(),
            write_pos: 0,
        })
    }

    // glue: append one encoded chunk to the temporary spill file
    fn append_bytes(&mut self, bytes: &[u8]) -> Result<i64, Error> {
        self.file
            .seek(SeekFrom::Start(self.write_pos))
            .map_err(|e| errors::new(format!("seek cursor spill file failed: {e}")))?;
        self.file
            .write_all(bytes)
            .map_err(|e| errors::new(format!("write cursor spill file failed: {e}")))?;
        let offset = self.write_pos;
        let len = bytes.len();
        self.write_pos = self.write_pos.saturating_add(len as u64);
        self.offsets.push((offset, len));
        Ok(i64::try_from(len).unwrap_or(i64::MAX))
    }

    // glue: read one encoded chunk back from the temporary spill file
    fn read_bytes(&mut self, chk_idx: usize) -> Result<Option<Vec<u8>>, Error> {
        let Some(&(offset, len)) = self.offsets.get(chk_idx) else {
            return Ok(None);
        };
        self.file
            .seek(SeekFrom::Start(offset))
            .map_err(|e| errors::new(format!("seek cursor spill file failed: {e}")))?;
        let mut buf = vec![0u8; len];
        self.file
            .read_exact(&mut buf)
            .map_err(|e| errors::new(format!("read cursor spill file failed: {e}")))?;
        Ok(Some(buf))
    }

    // glue: remove temporary spill file on close/drop
    fn cleanup(self) {
        let path = self.path;
        drop(self.file);
        let _ = std::fs::remove_file(path);
    }
}

// glue: resolve writable directory for cursor OOM spill temporary files
fn spill_temp_dir() -> PathBuf {
    let cfg = tidb_base::config::get_global_config();
    if !cfg.temp_storage_path.is_empty() {
        let p = Path::new(&cfg.temp_storage_path);
        if p.is_dir() || std::fs::create_dir_all(p).is_ok() {
            return p.to_path_buf();
        }
    }
    std::env::temp_dir()
}

struct RowContainerState {
    in_memory: Vec<Chunk>,
    in_disk: Option<SpilledCursorDisk>,
    spill_error: Option<Error>,
    closed: bool,
}

/// Eager row container for `COM_STMT_EXECUTE` cursor materialization with memory/disk
/// trackers and an OOM disk-spill [`ActionOnExceed`] hook.
pub struct CursorRowContainer {
    field_types: Vec<FieldType>,
    state: Mutex<RowContainerState>,
    mem_tracker: Arc<Tracker>,
    disk_tracker: Arc<Tracker>,
    action_spill: Mutex<Option<Arc<CursorSpillAction>>>,
    spilled: AtomicBool,
}

impl CursorRowContainer {
    /// Creates a new [`CursorRowContainer`] for rows matching `field_types`.
    // glue: constructor replacing chunk.NewRowContainer ahead of D01.10
    pub fn new(field_types: Vec<FieldType>, _chunk_size: usize) -> Arc<Self> {
        Arc::new(Self {
            field_types,
            state: Mutex::new(RowContainerState {
                in_memory: Vec::new(),
                in_disk: None,
                spill_error: None,
                closed: false,
            }),
            mem_tracker: new_tracker(LabelForRowContainer, -1),
            disk_tracker: new_tracker(LabelForRowContainer, -1),
            action_spill: Mutex::new(None),
            spilled: AtomicBool::new(false),
        })
    }

    /// Returns the container's memory tracker.
    // glue: accessor for CursorRowContainer memory tracker
    pub fn get_mem_tracker(&self) -> &Arc<Tracker> {
        &self.mem_tracker
    }

    /// Returns the container's disk tracker.
    // glue: accessor for CursorRowContainer disk tracker
    pub fn get_disk_tracker(&self) -> &Arc<Tracker> {
        &self.disk_tracker
    }

    /// Returns whether this container has spilled its chunks to temporary disk storage.
    // glue: inspect spill status
    pub fn is_spilled(&self) -> bool {
        self.spilled.load(Ordering::SeqCst)
    }

    /// Returns (creating on first call) the OOM spill action for this container.
    // glue: OOM disk spill action factory
    pub fn action_spill(self: &Arc<Self>) -> Arc<CursorSpillAction> {
        let mut slot = self.action_spill.lock();
        if let Some(existing) = slot.as_ref() {
            return Arc::clone(existing);
        }
        let action = Arc::new(CursorSpillAction {
            container: Arc::clone(self),
            base: BaseOOMAction::default(),
            triggered: AtomicBool::new(false),
        });
        *slot = Some(Arc::clone(&action));
        action
    }

    /// Appends a non-empty chunk into memory (or directly to disk if already spilled),
    /// charging the memory or disk tracker outside the container lock to prevent OOM deadlocks.
    // glue: append chunk with OOM-safe memory/disk accounting
    pub fn add(&self, chk: Chunk) -> Result<(), Error> {
        if chk.num_rows() == 0 {
            return Ok(());
        }

        // Fast path if already spilled or spilling on disk.
        let disk_bytes_opt = {
            let mut state = self.state.lock();
            if state.closed {
                return Err(errors::new("cursor row container is closed"));
            }
            if let Some(err) = state.spill_error.as_ref() {
                return Err(err.clone());
            }
            if let Some(disk) = state.in_disk.as_mut() {
                let codec = new_codec(self.field_types.clone());
                let encoded = codec.encode(&chk);
                let written = disk.append_bytes(&encoded)?;
                Some(written)
            } else {
                let usage = chk.memory_usage().max(0);
                state.in_memory.push(chk);
                // Unlock before consuming memory so CursorSpillAction can lock `state` without deadlocking.
                drop(state);
                self.mem_tracker.consume(usage)?;
                return Ok(());
            }
        };

        if let Some(written) = disk_bytes_opt {
            self.disk_tracker.consume(written)?;
        }
        Ok(())
    }

    /// Spills all currently buffered in-memory chunks to a temporary file and releases
    /// their accounted bytes from `mem_tracker`.
    // glue: spill in-memory chunks to temporary disk file on OOM
    pub fn spill_to_disk(&self) -> Result<(), Error> {
        let (disk_bytes, freed_mem) = {
            let mut state = self.state.lock();
            if state.closed || state.in_disk.is_some() {
                return Ok(());
            }
            let mut disk = match SpilledCursorDisk::create() {
                Ok(d) => d,
                Err(err) => {
                    state.spill_error = Some(err.clone());
                    return Err(err);
                }
            };
            let codec = new_codec(self.field_types.clone());
            let mut total_disk = 0i64;
            let chunks = std::mem::take(&mut state.in_memory);
            for chk in &chunks {
                let encoded = codec.encode(chk);
                match disk.append_bytes(&encoded) {
                    Ok(n) => total_disk = total_disk.saturating_add(n),
                    Err(err) => {
                        disk.cleanup();
                        state.spill_error = Some(err.clone());
                        return Err(err);
                    }
                }
            }
            state.in_disk = Some(disk);
            self.spilled.store(true, Ordering::SeqCst);
            let freed = self.mem_tracker.bytes_consumed().max(0);
            (total_disk, freed)
        };

        if disk_bytes > 0 {
            self.disk_tracker.consume(disk_bytes)?;
        }
        if freed_mem > 0 {
            let _ = self.mem_tracker.consume(-freed_mem);
        }
        Ok(())
    }

    /// Returns the total number of stored chunks (in memory or on disk).
    // glue: chunk count accessor
    pub fn num_chunks(&self) -> usize {
        let state = self.state.lock();
        if let Some(disk) = state.in_disk.as_ref() {
            disk.offsets.len()
        } else {
            state.in_memory.len()
        }
    }

    /// Reads the `chk_idx`-th chunk from memory or decodes it from the temporary spill file.
    // glue: chunk reader supporting both in-memory and spilled chunks
    pub fn get_chunk(&self, chk_idx: usize) -> Result<Option<Chunk>, Error> {
        let mut state = self.state.lock();
        if state.closed {
            return Ok(None);
        }
        if let Some(err) = state.spill_error.as_ref() {
            return Err(err.clone());
        }
        if let Some(disk) = state.in_disk.as_mut() {
            let Some(buf) = disk.read_bytes(chk_idx)? else {
                return Ok(None);
            };
            let codec = new_codec(self.field_types.clone());
            let (chk, _) = codec.decode(Bytes::from(buf));
            Ok(Some(chk))
        } else {
            Ok(state.in_memory.get(chk_idx).cloned())
        }
    }

    /// Closes the container, finishes any registered spill action, detaches trackers,
    /// releases memory/disk accounting, and deletes any temporary spill file.
    // glue: release container memory, disk file, and tracker bindings
    pub fn close(&self) -> Result<(), Error> {
        if let Some(action) = self.action_spill.lock().as_ref() {
            action.set_finished();
        }
        let disk_to_clean = {
            let mut state = self.state.lock();
            state.closed = true;
            state.in_memory.clear();
            state.in_disk.take()
        };
        if let Some(disk) = disk_to_clean {
            disk.cleanup();
        }
        let mem_used = self.mem_tracker.bytes_consumed();
        if mem_used != 0 {
            let _ = self.mem_tracker.consume(-mem_used);
        }
        let disk_used = self.disk_tracker.bytes_consumed();
        if disk_used != 0 {
            let _ = self.disk_tracker.consume(-disk_used);
        }
        let _ = self.mem_tracker.detach();
        let _ = self.disk_tracker.detach();
        Ok(())
    }
}

impl Drop for CursorRowContainer {
    // glue: guarantee temp spill file and tracker cleanup even on unwind
    fn drop(&mut self) {
        let _ = self.close();
    }
}

/// OOM spill action for [`CursorRowContainer`] (wrapped with `DefCursorFetchSpillPriority`
/// when `tidb_enable_tmp_storage_on_oom` is enabled).
pub struct CursorSpillAction {
    container: Arc<CursorRowContainer>,
    base: BaseOOMAction,
    triggered: AtomicBool,
}

impl ActionOnExceed for CursorSpillAction {
    // glue: spill once on OOM, otherwise escalate to fallback action
    fn action(&self, t: &Arc<Tracker>) -> Result<(), Error> {
        if self.base.is_finished() {
            return self.base.trigger_fall_back_action(t);
        }
        if !self.triggered.swap(true, Ordering::SeqCst) && self.container.spill_to_disk().is_ok() {
            return Ok(());
        }
        self.base.trigger_fall_back_action(t)
    }

    // glue: BaseOOMAction forwarding
    fn set_fallback(&self, a: Option<ActionRef>) {
        self.base.set_fallback(a);
    }

    // glue: BaseOOMAction forwarding
    fn get_fallback(&self) -> Option<ActionRef> {
        self.base.get_fallback()
    }

    // glue: BaseOOMAction priority
    fn get_priority(&self) -> i64 {
        DefSpillPriority
    }

    // glue: BaseOOMAction forwarding
    fn set_finished(&self) {
        self.base.set_finished();
    }

    // glue: BaseOOMAction forwarding
    fn is_finished(&self) -> bool {
        self.base.is_finished()
    }
}

/// Forward-only reader over a [`CursorRowContainer`], matching Go `chunk.RowContainerReader`.
pub struct CursorRowContainerReader {
    rc: Arc<CursorRowContainer>,
    chk_idx: usize,
    row_idx: usize,
    current_chk: Option<Chunk>,
    err: Option<Error>,
    closed: bool,
}

impl CursorRowContainerReader {
    /// Creates a new forward-only reader positioned at the first row (or `End()` if empty).
    // glue: constructor matching chunk.NewRowContainerReader
    pub fn new(rc: Arc<CursorRowContainer>) -> Self {
        let mut reader = Self {
            rc,
            chk_idx: 0,
            row_idx: 0,
            current_chk: None,
            err: None,
            closed: false,
        };
        reader.load_next_chunk();
        reader
    }

    // glue: advance to next non-empty chunk in container
    fn load_next_chunk(&mut self) {
        self.current_chk = None;
        self.row_idx = 0;
        while !self.closed {
            match self.rc.get_chunk(self.chk_idx) {
                Ok(Some(chk)) => {
                    self.chk_idx += 1;
                    if chk.num_rows() > 0 {
                        self.current_chk = Some(chk);
                        return;
                    }
                }
                Ok(None) => return,
                Err(err) => {
                    self.err = Some(err);
                    return;
                }
            }
        }
    }

    /// Advances to the next row and returns whether a valid row is now current.
    // glue: advance RowContainerReader
    pub fn advance(&mut self) -> bool {
        if self.closed {
            self.current_chk = None;
            return false;
        }
        if let Some(chk) = self.current_chk.as_ref() {
            self.row_idx += 1;
            if self.row_idx < chk.num_rows() {
                return true;
            }
        }
        self.load_next_chunk();
        self.current_chk.is_some()
    }

    /// Returns whether the reader currently points to a valid row (`current_row() != End()`).
    // glue: check if RowContainerReader has a valid current row
    pub fn has_current(&self) -> bool {
        !self.closed
            && self
                .current_chk
                .as_ref()
                .is_some_and(|c| self.row_idx < c.num_rows())
    }

    /// Returns the current row (or `Row::default()` when exhausted).
    // glue: borrow current row from RowContainerReader
    pub fn current_row(&self) -> Row<'_> {
        if self.closed {
            return Row::default();
        }
        match self.current_chk.as_ref() {
            Some(chk) if self.row_idx < chk.num_rows() => chk.get_row(self.row_idx),
            _ => Row::default(),
        }
    }

    /// Returns any error encountered while reading chunks.
    // glue: error accessor
    pub fn error(&self) -> Option<&Error> {
        self.err.as_ref()
    }

    /// Closes the reader and drops its cached chunk.
    // glue: close reader
    pub fn close(&mut self) {
        self.closed = true;
        self.current_chk = None;
    }
}

// ---------------------------------------------------------------------------
// Go `pkg/server/internal/resultset/cursor.go` interfaces and implementations
// ---------------------------------------------------------------------------

/// Forward-only row iterator for server-side cursors (Go `resultset.RowIterator`).
#[async_trait]
pub trait RowIterator: Send {
    /// Advances to the next row and returns whether a valid row is now current.
    // glue: interface method RowIterator.Next
    async fn next(&mut self, ctx: &mut dyn QueryCtx) -> bool;

    /// Ensures the iterator is initialized and returns whether `current_row() != end()`.
    // glue: interface method RowIterator.Current
    async fn current(&mut self, ctx: &mut dyn QueryCtx) -> bool;

    /// Borrows the current row, or [`Row::default()`] (`End()`) when exhausted.
    // glue: borrow current row after async current()/next()
    fn current_row(&self) -> Row<'_>;

    /// Returns the invalid end row sentinel (`Row::default()`).
    // glue: interface method RowIterator.End
    fn end(&self) -> Row<'static> {
        Row::default()
    }

    /// Returns any error encountered during iteration.
    // glue: interface method RowIterator.Error
    fn error(&self) -> Option<&Error>;

    /// Closes the iterator and releases underlying resources.
    // glue: interface method RowIterator.Close
    async fn close(&mut self, ctx: &mut dyn QueryCtx);
}

/// Extends [`driver::ResultSet`] with a [`RowIterator`] for `COM_STMT_FETCH`
/// (Go `resultset.CursorResultSet`).
#[async_trait]
pub trait CursorResultSet: driver::ResultSet {
    /// Returns the cursor's row iterator.
    // glue: interface method CursorResultSet.GetRowIterator
    fn get_row_iterator(&mut self) -> &mut dyn RowIterator;
}

/// Notifier invoked when `COM_STMT_FETCH` completes a batch (Go `resultset.FetchNotifier`).
pub trait FetchNotifier {
    /// Invoked after a cursor fetch batch finishes.
    // glue: interface method FetchNotifier.OnFetchReturned
    fn on_fetch_returned(&mut self);
}

/// Wraps a drained result set's metadata and [`CursorRowContainerReader`] into an eager
/// [`CursorResultSet`], matching Go `cursor.go:50-57`.
// go: WrapWithRowContainerCursor L1
pub fn wrap_with_row_container_cursor(
    rs: Option<Box<dyn driver::ResultSet>>,
    columns: Vec<Info>,
    field_types: Vec<FieldType>,
    row_container: CursorRowContainerReader,
) -> Box<dyn CursorResultSet> {
    Box::new(TidbCursorResultSet {
        rs,
        columns,
        field_types,
        reader: RowContainerReaderIter {
            reader: row_container,
        },
        closed: false,
    })
}

/// Eager cursor result set reading pre-materialized rows from a [`CursorRowContainer`].
pub struct TidbCursorResultSet {
    rs: Option<Box<dyn driver::ResultSet>>,
    columns: Vec<Info>,
    field_types: Vec<FieldType>,
    reader: RowContainerReaderIter,
    closed: bool,
}

#[async_trait]
impl driver::ResultSet for TidbCursorResultSet {
    // glue: CursorResultSet delegates metadata/chunk creation
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        Ok(chunk::new(&self.field_types, 32, 1024))
    }

    // glue: eager cursor rows are read via get_row_iterator()
    async fn next(&mut self, _ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        Ok(())
    }

    // glue: eager cursor underlying ResultSet is already finished
    async fn finish(&mut self, _ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        Ok(())
    }

    // glue: close reader and optional wrapped ResultSet
    async fn close(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.closed = true;
        self.reader.close(ctx).await;
        if let Some(mut rs) = self.rs.take() {
            rs.close(ctx).await?;
        }
        Ok(())
    }

    // glue: closed accessor
    fn is_closed(&self) -> bool {
        self.closed
    }

    // glue: cached columns from this execution (never shared across executions; R19/R20)
    fn columns<'a>(&'a mut self, _ctx: &dyn QueryCtx) -> Result<&'a [Info], Error> {
        Ok(&self.columns)
    }

    // glue: field types accessor
    fn field_types(&mut self, _ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
        Ok(self.field_types.clone())
    }

    // glue: eager cursor cannot detach again
    fn try_detach(&mut self, _ctx: &dyn QueryCtx) -> Result<bool, Error> {
        Ok(false)
    }

    // glue: forward FetchNotifier hook to wrapped ResultSet if present
    fn on_fetch_returned(&mut self) {
        if let Some(rs) = self.rs.as_mut() {
            rs.on_fetch_returned();
        }
    }

    // glue: downcast to CursorResultSet in ClientConn::write_result_set
    fn as_cursor_mut(&mut self) -> Option<&mut dyn CursorResultSet> {
        Some(self)
    }
}

#[async_trait]
impl CursorResultSet for TidbCursorResultSet {
    /// Returns the eager cursor's [`RowContainerReaderIter`].
    // go: tidbCursorResultSet.GetRowIterator L1
    fn get_row_iterator(&mut self) -> &mut dyn RowIterator {
        &mut self.reader
    }
}

/// [`RowIterator`] adapter over [`CursorRowContainerReader`].
pub struct RowContainerReaderIter {
    reader: CursorRowContainerReader,
}

#[async_trait]
impl RowIterator for RowContainerReaderIter {
    /// Advances the row container reader to the next row.
    // go: rowContainerReaderIter.Next L1
    async fn next(&mut self, _ctx: &mut dyn QueryCtx) -> bool {
        self.reader.advance()
    }

    /// Returns whether the row container reader is positioned at a valid row.
    // go: rowContainerReaderIter.Current L1
    async fn current(&mut self, _ctx: &mut dyn QueryCtx) -> bool {
        self.reader.has_current()
    }

    // glue: borrow current row from RowContainerReader
    fn current_row(&self) -> Row<'_> {
        self.reader.current_row()
    }

    // glue: forward error from RowContainerReader
    fn error(&self) -> Option<&Error> {
        self.reader.error()
    }

    // glue: close underlying RowContainerReader
    async fn close(&mut self, _ctx: &mut dyn QueryCtx) {
        self.reader.close();
    }
}

/// Wraps a detached [`driver::ResultSet`] into a lazy [`CursorResultSet`], matching Go
/// `cursor.go:98-108`.
// go: WrapWithLazyCursor L1
pub fn wrap_with_lazy_cursor(
    rs: Box<dyn driver::ResultSet>,
    columns: Vec<Info>,
    field_types: Vec<FieldType>,
    capacity: usize,
    max_chunk_size: usize,
) -> Box<dyn CursorResultSet> {
    let chk = chunk::new(&field_types, capacity, max_chunk_size);
    Box::new(TidbLazyCursorResultSet {
        columns,
        field_types,
        iter: LazyRowIterator {
            rs,
            err: None,
            chk,
            idx_in_chk: 0,
            started: false,
            closed: false,
        },
    })
}

/// Lazy cursor result set streaming chunks on demand during `COM_STMT_FETCH`.
pub struct TidbLazyCursorResultSet {
    columns: Vec<Info>,
    field_types: Vec<FieldType>,
    iter: LazyRowIterator,
}

#[async_trait]
impl driver::ResultSet for TidbLazyCursorResultSet {
    // glue: allocate chunk matching schema
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        self.iter.rs.new_chunk()
    }

    // glue: delegate Next to inner detached ResultSet
    async fn next(&mut self, ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
        self.iter.rs.next(ctx, req).await
    }

    // glue: delegate Finish to inner detached ResultSet
    async fn finish(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.iter.rs.finish(ctx).await
    }

    // glue: delegate Close to iterator
    async fn close(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.iter.close(ctx).await;
        Ok(())
    }

    // glue: delegate IsClosed
    fn is_closed(&self) -> bool {
        self.iter.closed || self.iter.rs.is_closed()
    }

    // glue: return columns for this execution (never cached on PlanCacheStmt; R19/R20)
    fn columns<'a>(&'a mut self, _ctx: &dyn QueryCtx) -> Result<&'a [Info], Error> {
        Ok(&self.columns)
    }

    // glue: return field types
    fn field_types(&mut self, _ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
        Ok(self.field_types.clone())
    }

    // glue: already detached
    fn try_detach(&mut self, _ctx: &dyn QueryCtx) -> Result<bool, Error> {
        Ok(false)
    }

    // glue: forward FetchNotifier hook to inner detached ResultSet
    fn on_fetch_returned(&mut self) {
        self.iter.rs.on_fetch_returned();
    }

    // glue: downcast to CursorResultSet in ClientConn::write_result_set
    fn as_cursor_mut(&mut self) -> Option<&mut dyn CursorResultSet> {
        Some(self)
    }
}

#[async_trait]
impl CursorResultSet for TidbLazyCursorResultSet {
    /// Returns the lazy cursor's [`LazyRowIterator`].
    // go: tidbLazyCursorResultSet.GetRowIterator L1
    fn get_row_iterator(&mut self) -> &mut dyn RowIterator {
        &mut self.iter
    }
}

/// Lazy [`RowIterator`] pulling chunks on demand from a detached [`driver::ResultSet`].
pub struct LazyRowIterator {
    rs: Box<dyn driver::ResultSet>,
    err: Option<Error>,
    chk: Chunk,
    idx_in_chk: usize,
    started: bool,
    closed: bool,
}

#[async_trait]
impl RowIterator for LazyRowIterator {
    /// Advances to the next row, fetching a new chunk from `rs` when the current chunk is
    /// exhausted, matching Go `cursor.go:122-145`.
    // go: lazyRowIterator.Next L1
    async fn next(&mut self, ctx: &mut dyn QueryCtx) -> bool {
        if !self.started {
            self.started = true;
        }
        if self.closed || self.err.is_some() {
            return false;
        }

        self.idx_in_chk += 1;

        if self.idx_in_chk >= self.chk.num_rows() {
            // Reached the end of the buffered chunk; fetch the next batch.
            self.chk.reset();
            if let Err(err) = self.rs.next(ctx, &mut self.chk).await {
                self.err = Some(err);
                self.chk.reset();
                return false;
            }
            if self.chk.num_rows() == 0 {
                // Reached end of stream.
                return false;
            }
            self.idx_in_chk = 0;
        }

        true
    }

    /// Initializes the lazy iterator on first call and returns whether a valid row is current,
    /// matching Go `cursor.go:147-157`.
    // go: lazyRowIterator.Current L1
    async fn current(&mut self, ctx: &mut dyn QueryCtx) -> bool {
        if !self.started {
            return self.next(ctx).await;
        }
        if self.closed || self.err.is_some() || self.chk.num_rows() == 0 {
            return false;
        }
        self.idx_in_chk < self.chk.num_rows()
    }

    // glue: borrow current row from the buffered chunk
    fn current_row(&self) -> Row<'_> {
        if !self.started
            || self.closed
            || self.err.is_some()
            || self.chk.num_rows() == 0
            || self.idx_in_chk >= self.chk.num_rows()
        {
            return Row::default();
        }
        self.chk.get_row(self.idx_in_chk)
    }

    /// Returns the invalid end row sentinel (`Row::default()`), matching Go `cursor.go:159-161`.
    // go: lazyRowIterator.End L1
    fn end(&self) -> Row<'static> {
        Row::default()
    }

    /// Returns any error encountered while fetching chunks, matching Go `cursor.go:163-165`.
    // go: lazyRowIterator.Error L1
    fn error(&self) -> Option<&Error> {
        self.err.as_ref()
    }

    /// Closes the underlying detached result set, matching Go `cursor.go:167-169`.
    // go: lazyRowIterator.Close L1
    async fn close(&mut self, ctx: &mut dyn QueryCtx) {
        if !self.closed {
            self.closed = true;
            let _ = self.rs.close(ctx).await;
        }
    }
}
