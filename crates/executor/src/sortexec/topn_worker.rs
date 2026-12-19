//! go-file: pkg/executor/sortexec/topn_worker.go
//!
//! Concurrent spill workers for `TopNExec` (`D12.5` + `D01.10` SP5b).
//!
//! Each `TopNWorker` pulls chunks from the shared `chunk_channel`, maintains its own
//! `SharedTopNHeap` (with `offset = 0` so all `Offset + Count` candidates are preserved for
//! multi-way merge), and cooperates with [`TopNSpillHelper`] via async `Notify` backpressure
//! (`wait_for_spill_done().await` outside `DoneGuard`).

use std::any::Any;
use std::sync::Arc;

use tidb_base::Error;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::row::RowHandle;
use tidb_memory::tracker::Tracker;
use tidb_parser::types::FieldType;
use tokio::sync::{Mutex as AsyncMutex, mpsc};

use super::heap;
use super::sort::SortKeys;
use super::sort_util::{DoneGuard, FinishCh, RowWithError, process_panic_and_log};
use super::topn::inject_top_n_random_fail;
use super::topn_spill::{SharedTopNHeap, TopNSpillHelper};

/// Shared receiving half of `TopNExec`'s bounded chunk channel.
pub type SharedTopNChunkChannel = Arc<AsyncMutex<mpsc::Receiver<(Chunk, DoneGuard)>>>;

/// `topNWorker` is used only when topn spill is triggered.
pub struct TopNWorker {
    worker_id_for_test: usize,

    chunk_channel: SharedTopNChunkChannel,
    err_output_chan: mpsc::Sender<RowWithError<RowHandle>>,
    finish_chan: FinishCh,

    chk_heap: SharedTopNHeap,
    mem_tracker: Arc<Tracker>,
    spill_helper: Arc<TopNSpillHelper>,

    // Captured executor metadata so workers never hold a back-pointer to `TopNExec`.
    ret_types: Vec<Arc<FieldType>>,
    init_cap: isize,
    max_chunk_size: isize,
    total_limit: u64,
    keys: SortKeys,
}

// go: newTopNWorker L2 (receives owned SortKeys and chunk metadata instead of *TopNExec back-pointer; DoneGuard travels with each Chunk [M-GO, M-CH])
#[allow(clippy::too_many_arguments)]
pub fn new_top_n_worker(
    id_for_test: usize,
    chunk_channel: SharedTopNChunkChannel,
    err_output_chan: mpsc::Sender<RowWithError<RowHandle>>,
    finish_chan: FinishCh,
    chk_heap: SharedTopNHeap,
    mem_tracker: Arc<Tracker>,
    spill_helper: Arc<TopNSpillHelper>,
    ret_types: Vec<Arc<FieldType>>,
    init_cap: isize,
    max_chunk_size: isize,
    total_limit: u64,
    keys: SortKeys,
) -> TopNWorker {
    TopNWorker {
        worker_id_for_test: id_for_test,
        chunk_channel,
        err_output_chan,
        finish_chan,
        chk_heap,
        mem_tracker,
        spill_helper,
        ret_types,
        init_cap,
        max_chunk_size,
        total_limit,
        keys,
    }
}

impl TopNWorker {
    // go: topNWorker.initWorker L2 (returns Result on mem_tracker attach error [M-MEM])
    pub fn init_worker(&self) -> Result<(), Error> {
        // Offset of heap in worker should be 0, as we need to spill all data.
        let mut h = self.chk_heap.lock();
        h.init(
            &self.ret_types,
            self.init_cap,
            self.max_chunk_size,
            self.keys.clone(),
            &self.mem_tracker,
            self.total_limit,
            0,
            &self.ret_types,
        )
    }

    // go: topNWorker.fetchChunksAndProcess L1 [M-GO]
    async fn fetch_chunks_and_process(&mut self) -> Result<(), Error> {
        while self.fetch_chunks_and_process_impl().await? {}
        Ok(())
    }

    // go: topNWorker.fetchChunksAndProcessImpl L2 (async Notify backpressure outside DoneGuard; returns Result instead of panicking on OOM [M-GO, M-CH, M-MEM])
    async fn fetch_chunks_and_process_impl(&mut self) -> Result<bool, Error> {
        // Park outside DoneGuard while a spill is active so syncer.wait() never deadlocks
        // and peak memory stays below the hard quota under Steal and NoSteal.
        if !self
            .spill_helper
            .wait_for_spill_done(&mut self.finish_chan)
            .await
        {
            return Ok(false);
        }

        let item = {
            let mut rx = self.chunk_channel.lock().await;
            tokio::select! {
                biased;
                _ = self.finish_chan.closed() => return Ok(false),
                opt = rx.recv() => opt,
            }
        };

        let Some((chk, _done)) = item else {
            return Ok(false);
        };

        self.inject_fail_point_for_top_n_worker(3);

        let mut h = self.chk_heap.lock();
        if !h.is_initialized {
            h.init(
                &self.ret_types,
                self.init_cap,
                self.max_chunk_size,
                self.keys.clone(),
                &self.mem_tracker,
                self.total_limit,
                0,
                &self.ret_types,
            )?;
        }
        if (h.chunks().len() as u64) < h.total_limit {
            h.chunks_mut().add(chk)?;
        } else {
            if !h.is_row_ptrs_init {
                h.init_ptrs()?;
                heap::init(&mut *h);
            }
            h.process_chk(&chk)?;
        }
        Ok(true)
    }

    // go: topNWorker.run L2 (catches panics via catch_unwind_future and sends errors/panics on err_output_chan [M-GO, M-PANIC])
    pub async fn run(&mut self) {
        let ret =
            tidb_base::panic_guard::catch_unwind_future(self.fetch_chunks_and_process()).await;
        let (r, bt): (Box<dyn Any + Send>, Option<String>) = match ret {
            Ok(Ok(())) => return,
            Ok(Err(err)) => (Box::new(err), None),
            Err((payload, bt)) => (payload, bt),
        };
        process_panic_and_log(&self.err_output_chan, r, bt).await;
    }

    // go: topNWorker.injectFailPointForTopNWorker L2 (failpoint SlowSomeWorkers not ported: no failpoints)
    fn inject_fail_point_for_top_n_worker(&self, trigger_factor: i32) {
        let _ = self.worker_id_for_test;
        inject_top_n_random_fail(trigger_factor);
    }
}
