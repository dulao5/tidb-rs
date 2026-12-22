//! go-file: pkg/executor/cte_table_reader.go
//!
//! `CTETableReaderExec`: scans rows from the current recursion iteration's `iterInTbl`,
//! populated by the parent [`crate::cte::CTEExec`].

use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::errors::errorf;
use tidb_base::gofmt::Arg;
use tidb_chunk::chunk::Chunk;

use crate::cteutil::StorageRC;
use crate::exec::ExecCtx;
use crate::internal::exec::executor::{BaseExecutorV2, Executor};

/// `CTETableReaderExec` scans data in `iter_in_tbl`, which is filled by the corresponding `CTEExec`.
pub struct CTETableReaderExec {
    pub(crate) base: BaseExecutorV2,
    pub(crate) iter_in_tbl: Arc<StorageRC>,
    pub(crate) chk_idx: usize,
    pub(crate) cur_iter: isize,
}

impl CTETableReaderExec {
    // glue: constructor for ExecutorBuilder::build_cte_table_reader
    pub fn new(base: BaseExecutorV2, iter_in_tbl: Arc<StorageRC>) -> Self {
        Self {
            base,
            iter_in_tbl,
            chk_idx: 0,
            cur_iter: 0,
        }
    }

    // go: CTETableReaderExec.reset L1
    fn reset(&mut self) {
        self.chk_idx = 0;
        self.cur_iter = 0;
    }
}

#[async_trait]
impl Executor for CTETableReaderExec {
    // glue: Go reflect.TypeOf(e).String() for Next tracing span name
    fn go_type_name(&self) -> &'static str {
        "*executor.CTETableReaderExec"
    }

    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }

    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    // go: CTETableReaderExec.Open L1
    async fn open(&mut self, ctx: &ExecCtx) -> Result<(), Error> {
        self.reset();
        self.base.open(ctx).await
    }

    // go: CTETableReaderExec.Next L2 (async BlockingPool offload for spilled iter_in_tbl [D01.10 SP8])
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        req.reset();

        // We should read `iterInTbl` from the beginning when the next iteration starts.
        // Can not directly judge whether to start the next iteration based on e.chkIdx,
        // because some operators(Selection) may use for loop to read all data in `iterInTbl`.
        let iter = self.iter_in_tbl.get_iter();
        if self.cur_iter != iter {
            if self.cur_iter > iter {
                return Err(errorf(
                    "invalid iteration for CTETableReaderExec (e.curIter: %d, e.iterInTbl.GetIter(): %d)",
                    &[Arg::from(self.cur_iter), Arg::from(iter)],
                ));
            }
            self.chk_idx = 0;
            self.cur_iter = iter;
        }
        if self.chk_idx < self.iter_in_tbl.num_chunks() {
            let mut copied = self
                .iter_in_tbl
                .get_chunk_copy_sel_async(self.chk_idx, ctx)
                .await?;
            // Need to copy chunk to make sure upper operators will not change chunk in iterInTbl.
            req.swap_columns(&mut copied);
            self.chk_idx += 1;
        }
        Ok(())
    }

    // go: CTETableReaderExec.Close L1
    async fn close(&mut self) -> Result<(), Error> {
        self.reset();
        self.base.close().await
    }
}
