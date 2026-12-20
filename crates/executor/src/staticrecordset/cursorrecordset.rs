//! go-file: pkg/executor/staticrecordset/cursorrecordset.go
//!
//! Cursor-handle wrapper (`cursorRecordSet`) that closes a tracked session cursor handle
//! automatically when the detached record set closes.

use std::sync::Arc;

use crate::glue::ResultField;
use tidb_base::Error;
use tidb_chunk::alloc::Allocator;
use tidb_chunk::chunk::Chunk;
use tidb_sessionctx::cursor::Handle as CursorHandle;

use crate::internal::exec::executor::Executor;
use crate::staticrecordset::StaticRecordSet;

/// Wraps a [`StaticRecordSet`] with a [`CursorHandle`] so the cursor handle closes automatically
/// when the record set closes (`pkg/executor/staticrecordset/cursorrecordset.go:30`).
pub struct CursorRecordSet {
    cursor: Arc<dyn CursorHandle>,
    record_set: StaticRecordSet,
}

/// WrapRecordSetWithCursor wraps a record set with a cursor handle. The cursor handle is closed
/// automatically when the record set is closed.
// go: WrapRecordSetWithCursor L1
pub fn wrap_record_set_with_cursor(
    cursor: Arc<dyn CursorHandle>,
    record_set: StaticRecordSet,
) -> CursorRecordSet {
    CursorRecordSet { cursor, record_set }
}

impl CursorRecordSet {
    /// Fields returns the result fields.
    // go: cursorRecordSet.Fields L1
    pub fn fields(&self) -> &[ResultField] {
        self.record_set.fields()
    }

    /// Next fetches the next chunk from the wrapped record set.
    // go: cursorRecordSet.Next L1
    pub async fn next(&mut self, req: &mut Chunk) -> Result<(), Error> {
        self.record_set.next(req).await
    }

    /// NewChunk creates a chunk matching the wrapped record set.
    // go: cursorRecordSet.NewChunk L1
    pub fn new_chunk(&self, alloc: Option<&dyn Allocator>) -> Result<Chunk, Error> {
        self.record_set.new_chunk(alloc)
    }

    /// Close closes the cursor handle and the underlying detached record set.
    // go: cursorRecordSet.Close L1
    pub async fn close(&mut self) -> Result<(), Error> {
        self.cursor.close();
        self.record_set.close().await
    }

    /// GetExecutor4Test exports the internal executor for test purpose.
    // go: cursorRecordSet.GetExecutor4Test L1
    pub fn get_executor4_test(&self) -> Option<&dyn Executor> {
        self.record_set.get_executor4_test()
    }

    /// Returns the tracked cursor handle.
    // glue: accessor for tests and diagnostics
    pub fn cursor_handle(&self) -> &Arc<dyn CursorHandle> {
        &self.cursor
    }
}

impl Drop for CursorRecordSet {
    // glue: guarantee cursor deregistration on unwind/drop
    fn drop(&mut self) {
        self.cursor.close();
    }
}
