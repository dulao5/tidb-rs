//! go-file: pkg/executor/staticrecordset/recordset.go
//!
//! Session-independent record set (`staticRecordSet`) produced by `recordSet.TryDetach`.

use crate::glue::ResultField;
use tidb_base::Error;
use tidb_chunk::alloc::Allocator;
use tidb_chunk::chunk::Chunk;

use crate::exec::ExecCtx;
use crate::internal::exec::executor::{self as exec, Executor};

/// Detached record set that owns a detached executor and its frozen [`ExecCtx`], independent of
/// the originating session (`pkg/executor/staticrecordset/recordset.go:31`).
pub struct StaticRecordSet {
    fields: Vec<ResultField>,
    executor: Option<Box<dyn Executor>>,
    exec_ctx: ExecCtx,
    sql_text: String,
}

/// New creates a new [`StaticRecordSet`].
// go: New L1
pub fn new(
    fields: Vec<ResultField>,
    executor: Box<dyn Executor>,
    exec_ctx: ExecCtx,
    sql_text: String,
) -> StaticRecordSet {
    StaticRecordSet {
        fields,
        executor: Some(executor),
        exec_ctx,
        sql_text,
    }
}

impl StaticRecordSet {
    /// Fields returns the result fields.
    // go: staticRecordSet.Fields L1
    pub fn fields(&self) -> &[ResultField] {
        &self.fields
    }

    /// Next fetches the next chunk from the detached executor.
    // go: staticRecordSet.Next L2 (logs Go's execute sql panic warning on kill/OOM errors, N3 §3.4 & Decision 10)
    pub async fn next(&mut self, req: &mut Chunk) -> Result<(), Error> {
        let Some(e) = self.executor.as_deref_mut() else {
            return Err(Error::plain("the record set is closed"));
        };
        let res = exec::next(&self.exec_ctx, e, req).await;
        if let Err(ref err) = res
            && tidb_memory::sqlkiller::is_runtime_kill_or_oom_error(err)
        {
            let stack = tidb_base::errors::format_backtrace_string(
                &std::backtrace::Backtrace::force_capture(),
            );
            tidb_base::log_warn!(
                "execute sql panic",
                "sql" => self.sql_text.as_str(),
                "stack" => stack.as_str(),
            );
        }
        res
    }

    /// NewChunk creates a chunk based on the top-level executor's `exec::new_first_chunk`.
    // go: staticRecordSet.NewChunk L1
    pub fn new_chunk(&self, alloc: Option<&dyn Allocator>) -> Result<Chunk, Error> {
        let Some(e) = self.executor.as_deref() else {
            return Err(Error::plain("the record set is closed"));
        };
        let Some(alloc) = alloc else {
            return Ok(exec::new_first_chunk(e));
        };
        Ok(alloc.alloc(
            e.ret_field_types(),
            e.init_cap().max(0) as usize,
            e.max_chunk_size().max(0) as usize,
        ))
    }

    /// Close closes the detached executor and drops it.
    // go: staticRecordSet.Close L1
    pub async fn close(&mut self) -> Result<(), Error> {
        let Some(mut e) = self.executor.take() else {
            return Ok(());
        };
        exec::close(&mut *e).await
    }

    /// GetExecutor4Test exports the internal executor for test purpose.
    // go: staticRecordSet.GetExecutor4Test L1
    pub fn get_executor4_test(&self) -> Option<&dyn Executor> {
        self.executor.as_deref()
    }
}
