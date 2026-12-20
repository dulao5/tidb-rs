//! go-file: pkg/server/internal/resultset/cursor.go
//!
//! Server-side cursor result sets (`TidbCursorResultSet` backed by an eager in-memory
//! [`CursorRowContainer`] tracked by the session `MemTracker`).

use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;
use tidb_base::{Error, errors};
use tidb_chunk::chunk::{self, Chunk};
use tidb_chunk::row::Row;
use tidb_memory::tracker::{LabelForRowContainer, Tracker, new_tracker};
use tidb_parser::types::FieldType;

use crate::column::Info;
use crate::driver::{self, QueryCtx};

// ---------------------------------------------------------------------------
// Eager in-memory row container for server-side cursor fetch
// (disk spill deferred until D01.10 ports chunk.ListInDisk)
// ---------------------------------------------------------------------------

struct RowContainerState {
    in_memory: Vec<Chunk>,
    closed: bool,
}

/// Eager in-memory row container for `COM_STMT_EXECUTE` cursor materialization tracked by
/// the session's `MemTracker` (with `LabelForCursorFetch` when attached).
///
/// Temporary disk spill on OOM is deferred until `D01.10` (`chunk.ListInDisk` with `0600` +
/// `O_EXCL`, encryption, and checksum); until then, exceeding the session memory quota runs
/// the session's configured OOM action cleanly.
pub struct CursorRowContainer {
    state: Mutex<RowContainerState>,
    mem_tracker: Arc<Tracker>,
}

impl CursorRowContainer {
    /// Creates a new [`CursorRowContainer`] for rows matching `field_types`.
    // glue: constructor replacing chunk.NewRowContainer ahead of D01.10
    pub fn new(_field_types: Vec<FieldType>, _chunk_size: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(RowContainerState {
                in_memory: Vec::new(),
                closed: false,
            }),
            mem_tracker: new_tracker(LabelForRowContainer, -1),
        })
    }

    /// Returns the container's memory tracker.
    // glue: accessor for CursorRowContainer memory tracker
    pub fn get_mem_tracker(&self) -> &Arc<Tracker> {
        &self.mem_tracker
    }

    /// Appends a non-empty chunk into memory, charging `mem_tracker` outside the container
    /// lock so session OOM actions apply cleanly without deadlocking.
    // glue: append chunk with in-memory MemTracker accounting
    pub fn add(&self, chk: Chunk) -> Result<(), Error> {
        if chk.num_rows() == 0 {
            return Ok(());
        }

        let usage = chk.memory_usage().max(0);
        {
            let mut state = self.state.lock();
            if state.closed {
                return Err(errors::new("cursor row container is closed"));
            }
            state.in_memory.push(chk);
        }
        self.mem_tracker.consume(usage)?;
        Ok(())
    }

    /// Returns the total number of stored in-memory chunks.
    // glue: chunk count accessor
    pub fn num_chunks(&self) -> usize {
        self.state.lock().in_memory.len()
    }

    /// Reads the `chk_idx`-th chunk from memory.
    // glue: chunk reader for in-memory cursor chunks
    pub fn get_chunk(&self, chk_idx: usize) -> Result<Option<Chunk>, Error> {
        let state = self.state.lock();
        if state.closed {
            return Ok(None);
        }
        Ok(state.in_memory.get(chk_idx).cloned())
    }

    /// Closes the container, detaches `mem_tracker`, and releases all accounted memory.
    // glue: release container memory and tracker binding
    pub fn close(&self) -> Result<(), Error> {
        {
            let mut state = self.state.lock();
            state.closed = true;
            state.in_memory.clear();
        }
        let mem_used = self.mem_tracker.bytes_consumed();
        if mem_used != 0 {
            let _ = self.mem_tracker.consume(-mem_used);
        }
        let _ = self.mem_tracker.detach();
        Ok(())
    }
}

impl Drop for CursorRowContainer {
    // glue: guarantee memory and tracker cleanup even on unwind
    fn drop(&mut self) {
        let _ = self.close();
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
    fn on_fetch_returned(&mut self, ctx: &mut dyn QueryCtx);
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

    // glue: Go `tidbCursorResultSet` embeds the `resultset.ResultSet` interface (which omits
    // `OnFetchReturned`), so `crs.(resultset.FetchNotifier)` is always false at both
    // `conn_stmt.go:454` and `conn.go:2559`. Keep this a no-op to match Go v8.5.8 even if a
    // wrapped `rs` is present.
    fn on_fetch_returned(&mut self, _ctx: &mut dyn QueryCtx) {}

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

/// Lazy cursor [`CursorResultSet`] pulling chunks on demand from a detached [`driver::ResultSet`]
/// (`pkg/server/internal/resultset/cursor.go:92`).
pub struct TidbLazyCursorResultSet {
    iter: LazyRowIterator,
}

/// WrapWithLazyCursor wraps a detached [`driver::ResultSet`] into a [`CursorResultSet`].
// go: WrapWithLazyCursor L1
pub fn wrap_with_lazy_cursor(
    rs: Box<dyn driver::ResultSet>,
    field_types: Vec<FieldType>,
    capacity: usize,
    max_chunk_size: usize,
) -> Box<dyn CursorResultSet> {
    let chk = chunk::new(&field_types, capacity, max_chunk_size);
    Box::new(TidbLazyCursorResultSet {
        iter: LazyRowIterator {
            rs,
            err: None,
            chk,
            idx_in_chk: 0,
            started: false,
        },
    })
}

#[async_trait]
impl driver::ResultSet for TidbLazyCursorResultSet {
    // glue: delegate to detached ResultSet
    fn new_chunk(&mut self) -> Result<Chunk, Error> {
        self.iter.rs.new_chunk()
    }

    // glue: delegate to detached ResultSet
    async fn next(&mut self, ctx: &mut dyn QueryCtx, req: &mut Chunk) -> Result<(), Error> {
        self.iter.rs.next(ctx, req).await
    }

    // glue: delegate to detached ResultSet
    async fn finish(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.iter.rs.finish(ctx).await
    }

    // glue: delegate to detached ResultSet
    async fn close(&mut self, ctx: &mut dyn QueryCtx) -> Result<(), Error> {
        self.iter.rs.close(ctx).await
    }

    // glue: delegate to detached ResultSet
    fn is_closed(&self) -> bool {
        self.iter.rs.is_closed()
    }

    // glue: delegate to detached ResultSet
    fn columns<'a>(&'a mut self, ctx: &dyn QueryCtx) -> Result<&'a [Info], Error> {
        self.iter.rs.columns(ctx)
    }

    // glue: delegate to detached ResultSet
    fn field_types(&mut self, ctx: &dyn QueryCtx) -> Result<Vec<FieldType>, Error> {
        self.iter.rs.field_types(ctx)
    }

    // glue: downcast to CursorResultSet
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

/// Chunk-by-chunk [`RowIterator`] over a detached [`driver::ResultSet`]
/// (`pkg/server/internal/resultset/cursor.go:114`).
pub struct LazyRowIterator {
    rs: Box<dyn driver::ResultSet>,
    err: Option<Error>,
    chk: Chunk,
    idx_in_chk: usize,
    started: bool,
}

#[async_trait]
impl RowIterator for LazyRowIterator {
    /// Advances to the next row, pulling the next chunk lazily when the current chunk is exhausted.
    // go: lazyRowIterator.Next L1
    async fn next(&mut self, ctx: &mut dyn QueryCtx) -> bool {
        if !self.started {
            self.started = true;
            self.idx_in_chk = 0;
        } else {
            self.idx_in_chk += 1;
        }

        if self.idx_in_chk >= self.chk.num_rows() {
            if let Err(err) = self.rs.next(ctx, &mut self.chk).await {
                self.err = Some(err);
                self.chk.reset();
                return false;
            }
            if self.chk.num_rows() == 0 {
                return false;
            }
            self.idx_in_chk = 0;
        }
        true
    }

    /// Initializes the iterator on first access and returns whether a valid row is current.
    // go: lazyRowIterator.Current L1
    async fn current(&mut self, ctx: &mut dyn QueryCtx) -> bool {
        if !self.started {
            return self.next(ctx).await;
        }
        self.chk.num_rows() > 0 && self.idx_in_chk < self.chk.num_rows()
    }

    // glue: borrow current row from LazyRowIterator
    fn current_row(&self) -> Row<'_> {
        if !self.started || self.idx_in_chk >= self.chk.num_rows() {
            return Row::default();
        }
        self.chk.get_row(self.idx_in_chk)
    }

    /// Returns the invalid end row sentinel.
    // go: lazyRowIterator.End L1
    fn end(&self) -> Row<'static> {
        Row::default()
    }

    /// Returns any error encountered during lazy chunk fetching.
    // go: lazyRowIterator.Error L1
    fn error(&self) -> Option<&Error> {
        self.err.as_ref()
    }

    /// Closes the underlying detached result set.
    // go: lazyRowIterator.Close L1
    async fn close(&mut self, ctx: &mut dyn QueryCtx) {
        let _ = self.rs.close(ctx).await;
    }
}
