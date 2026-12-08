//! go-file: pkg/executor/join/merge_join.go
//!
//! The shell of `MergeJoinExec` (CLAUDE.md rule 14; spec `specs/D12.8-merge-join/spec.md`
//! §4.2): it owns the children, the executor's memory and disk trackers and the
//! `Open` / `Next` / `Close` protocol, and reads the children where the core
//! (`merge_join_core.rs`) stops (`fetchNextChunk`). Go's merge join has no goroutine; the
//! shell runs on the statement's task. KILL and the statement's cancellation are checked by
//! the children's `exec::next` (Go: the same, the merge join itself checks nothing).

use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_memory::tracker::{Tracker, new_tracker};

use super::merge_join_core::{GroupStep, MergeJoinCore, MergeJoinTable, NextStep};
use crate::exec::ExecCtx;
use crate::internal::exec::executor::{self as exec, BaseExecutor, BaseExecutorV2, Executor};

/// MergeJoinExec implements the merge join algorithm.
/// This operator assumes that two iterators of both sides
/// will provide required order on join condition:
/// 1. For equal-join, one of the join key from each side
///    matches the order given.
/// 2. For other cases its preferred not to use SMJ and operator
///    will throw error.
///
/// Go's `StmtCtx` field is set by the builder and never read: not kept.
pub struct MergeJoinExec {
    pub(crate) base: BaseExecutor,

    /// The algorithm state (`CompareFuncs`, `Joiner`, `IsOuterJoin`, `Desc`, the two
    /// tables, `hasMatch`, `hasNull`).
    pub core: MergeJoinCore,

    pub(crate) mem_tracker: Option<Arc<Tracker>>,
    pub(crate) disk_tracker: Option<Arc<Tracker>>,
}

/// A merge join over `base` (whose children are the left and the right side) and `core`.
// glue: the MergeJoinExec composite literal (BaseExecutor part)
pub fn new_merge_join_exec(base: BaseExecutor, core: MergeJoinCore) -> MergeJoinExec {
    MergeJoinExec {
        base,
        core,
        mem_tracker: None,
        disk_tracker: None,
    }
}

/// Go consumes the chunk's growth before it looks at `exec.Next`'s error (its `Consume`
/// panics first); the order is kept.
// go: MergeJoinTable.fetchNextChunk L1
async fn fetch_next_chunk(
    ctx: &ExecCtx,
    t: &mut MergeJoinTable,
    child: &mut dyn Executor,
) -> Result<(), Error> {
    let chk = t
        .child_chunk
        .as_mut()
        .expect("invalid memory address or nil pointer dereference");
    let old_mem_usage = chk.memory_usage();
    let err = exec::next(ctx, child, chk).await;
    let consumed = t
        .mem_tracker
        .as_ref()
        .expect("invalid memory address or nil pointer dereference")
        .consume(chk.memory_usage() - old_mem_usage);
    consumed?;
    err?;
    t.executed = chk.num_rows() == 0;
    Ok(())
}

impl MergeJoinExec {
    /// `e.InnerTable.fetchNextInnerGroup(ctx, e)`: the core's resumable steps, with the
    /// child read where they stop.
    // glue: drives the core's resumable fetchNextInnerGroup, reading the child at each fetchNextChunk (rule 14)
    async fn fetch_next_inner_group(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        let t = &mut self.core.inner_table;
        let child = self.base.base.meta.children(t.child_index as isize);
        t.start_inner_group()?;
        while t.fetch_next_inner_group()? == GroupStep::NeedChunk {
            fetch_next_chunk(ctx, t, child.as_mut()).await?;
        }
        Ok(())
    }

    /// `e.OuterTable.fetchNextOuterGroup(ctx, e, requiredRows)`: the core's steps, with the
    /// child read between them.
    // glue: drives the core's resumable fetchNextOuterGroup, reading the child at fetchNextChunk (rule 14)
    async fn fetch_next_outer_group(
        &mut self,
        ctx: &ExecCtx,
        required_rows: isize,
    ) -> Result<(), Error> {
        let core = &mut self.core;
        let t = &mut core.outer_table;
        if t.fetch_next_outer_group(&core.ctx, core.is_outer_join, required_rows)?
            == GroupStep::NeedChunk
        {
            let child = self.base.base.meta.children(t.child_index as isize);
            fetch_next_chunk(ctx, t, child.as_mut()).await?;
            t.fetch_next_outer_group_after_fetch(&core.ctx)?;
        }
        Ok(())
    }
}

#[async_trait]
impl Executor for MergeJoinExec {
    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base.base
    }
    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base.base
    }

    /// Open implements the Executor Open interface.
    ///
    /// The statement's trackers are in the execution context (Go reads them from the
    /// session's statement context); `MaxChunkSize()` is read here for the tables (N2).
    // go: MergeJoinExec.Open L2 (the statement's trackers from ExecCtx [M-CTX])
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.base.base.open(ctx).await?;

        let id = self.base.base.meta.id();
        let mem_tracker = new_tracker(id, -1);
        self.mem_tracker = Some(Arc::clone(&mem_tracker));
        if let Some(stmt_tracker) = &ctx.stmt.mem_tracker {
            mem_tracker.attach_to(stmt_tracker)?;
        }
        let disk_tracker = new_tracker(id, -1);
        self.disk_tracker = Some(Arc::clone(&disk_tracker));
        if let Some(stmt_tracker) = &ctx.stmt.disk_tracker {
            disk_tracker.attach_to(stmt_tracker)?;
        }

        self.core.ctx.max_chunk_size = self.max_chunk_size().max(0) as usize;
        self.core.set_eval_state(ctx.eval_state.clone());
        let core = &mut self.core;
        let meta = &mut self.base.base.meta;
        let inner_child = meta.children(core.inner_table.child_index as isize);
        core.inner_table
            .init(inner_child.as_ref(), &core.ctx, &mem_tracker, &disk_tracker)?;
        let outer_child = meta.children(core.outer_table.child_index as isize);
        core.outer_table
            .init(outer_child.as_ref(), &core.ctx, &mem_tracker, &disk_tracker)?;
        Ok(())
    }

    /// Next implements the Executor Next interface.
    /// Note the inner group collects all identical keys in a group across multiple chunks, but the outer group just covers
    /// the identical keys within a chunk, so identical keys may cover more than one chunk.
    // go: MergeJoinExec.Next L2 (the loop is the core's next_step; the group fetches read the children here, rule 14; no failpoint)
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();
        self.core.begin_next();
        loop {
            match self.core.next_step(req)? {
                NextStep::Done => return Ok(()),
                NextStep::FetchInnerGroup => self.fetch_next_inner_group(ctx).await?,
                NextStep::FetchOuterGroup(required_rows) => {
                    self.fetch_next_outer_group(ctx, required_rows).await?
                }
            }
        }
    }

    /// Close implements the Executor Close interface.
    // go: MergeJoinExec.Close L1
    async fn close(&mut self) -> Result<(), Error> {
        self.core.inner_table.finish()?;
        self.core.outer_table.finish()?;

        self.core.has_match = false;
        self.core.has_null = false;
        self.mem_tracker = None;
        self.disk_tracker = None;
        self.base.base.close().await
    }
}

/// Releases what the executor's trackers hold when it is dropped without `Close` (a statement
/// future cancelled mid-`.await`): the row container's chunks and the child chunks are
/// accounted under the executor's tracker, which is attached to the statement's.
impl Drop for MergeJoinExec {
    // glue: N3 §3.5 & A1 (drop-safety guard; the SqlKiller signal is preserved)
    fn drop(&mut self) {
        if let Some(mem_tracker) = &self.mem_tracker {
            let _ = mem_tracker.replace_bytes_used(0);
            let _ = mem_tracker.detach_without_resetting_killer();
        }
        if let Some(disk_tracker) = &self.disk_tracker {
            let _ = disk_tracker.replace_bytes_used(0);
            let _ = disk_tracker.detach_without_resetting_killer();
        }
    }
}

#[cfg(test)]
impl MergeJoinExec {
    /// The executor's memory tracker (`None` after `Close`).
    // glue: test accessor
    pub(crate) fn mem_tracker_for_test(&self) -> Option<&Arc<Tracker>> {
        self.mem_tracker.as_ref()
    }
}
