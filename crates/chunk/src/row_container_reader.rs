//! go-file: pkg/util/chunk/row_container_reader.go
//!
//! Forward-only prefetching iterator over a [`RowContainer`] (block D01.10, Part 4 / `SP4`;
//! spec `specs/D01.10-spill/spec.md` §4 Part 4).
//!
//! Mapping:
//! - Go's `NewRowContainerReader` spawns a goroutine feeding a buffered `chan Row` (capacity
//!   `2 * assumeChunkSize` or `1024`) and uses `runtime.SetFinalizer` as a leak net.
//! - Here [`RowContainerReader`] holds a shallow copy of the [`RowContainer`] (`Arc`-backed)
//!   and prefetches whole `Arc<Chunk>`s into a bounded channel (`2` chunks in flight, matching
//!   Go's `2 * assumeChunkSize` memory budget while avoiding per-row channel overhead).
//! - Two execution modes are provided:
//!   - [`new_row_container_reader`]: Go-compatible synchronous API backed by a bounded
//!     `std::sync::mpsc::sync_channel` and worker thread; safe to call from both plain tests
//!     and Tokio runtimes without panicking. Dropping the receiver on `close()` immediately
//!     unblocks the worker even if the channel is full.
//!   - [`new_row_container_reader_async`]: `NoSteal`-safe async API backed by
//!     `tokio::sync::mpsc::channel` and `BlockingPool::try_spawn_blocking` (falling back to
//!     `BlockingPool::spawn_blocking` / `Handle::spawn_blocking`); consumers advance via
//!     [`RowContainerReader::next_async`] and close deterministically via
//!     [`RowContainerReader::close_async`].
//! - Deterministic RAII [`Drop`] replaces Go's `runtime.SetFinalizer`: dropping an unclosed
//!   reader cancels the worker and drops the receiver so the worker exits cleanly with zero leaks.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver as SyncReceiver};
use std::thread::JoinHandle as StdJoinHandle;

use tidb_base::Error;
use tidb_runtime::{BlockingKind, BlockingPool};
use tokio::runtime::Handle;
use tokio::sync::mpsc as tokio_mpsc;
use tokio::task::JoinHandle as TokioJoinHandle;

use crate::chunk::Chunk;
use crate::row::{Row, RowHandle};
use crate::row_container::RowContainer;

/// Bounded chunk prefetch depth (2 chunks = Go's `2 * assumeChunkSize` row buffer).
const PREFETCH_CHUNK_CAP: usize = 2;

enum ReaderChannel {
    Sync {
        rx: Option<SyncReceiver<Result<Arc<Chunk>, Error>>>,
        worker: Option<StdJoinHandle<()>>,
    },
    Async {
        rx: Option<tokio_mpsc::Receiver<Result<Arc<Chunk>, Error>>>,
        worker: Option<TokioJoinHandle<()>>,
    },
}

/// Forward-only prefetching iterator for a [`RowContainer`] (in-memory or spilled to disk).
///
/// Usage (sync):
/// ```ignore
/// let mut iter = new_row_container_reader(&rc);
/// while iter.current() != iter.end() {
///     let row = iter.current();
///     ...
///     iter.next();
/// }
/// iter.close();
/// if let Some(err) = iter.error() { ... }
/// ```
pub struct RowContainerReader {
    rc: RowContainer,
    cancelled: Arc<AtomicBool>,
    channel: ReaderChannel,
    /// Computed row-buffer capacity matching Go's `initializeChannel` sizing logic.
    row_channel_cap: usize,
    /// Currently active chunk being stepped through row by row.
    cur_chunk: Option<Arc<Chunk>>,
    /// Index of the next row to read in `cur_chunk`.
    next_row_idx: usize,
    /// Currently yielded row (returned by `current()`).
    current_row: Option<RowHandle>,
    /// Error propagated from `rc.get_chunk(...)` (e.g., `spill_error` or I/O error).
    err: Option<Error>,
}

impl std::fmt::Debug for RowContainerReader {
    // glue: manual Debug
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RowContainerReader")
            .field("row_channel_cap", &self.row_channel_cap)
            .field("next_row_idx", &self.next_row_idx)
            .field("has_current", &self.current_row.is_some())
            .field("has_err", &self.err.is_some())
            .finish()
    }
}

impl Drop for RowContainerReader {
    // glue: deterministic RAII cleanup replacing Go runtime.SetFinalizer
    fn drop(&mut self) {
        self.close();
    }
}

/// NewRowContainerReader creates a forward-only prefetching iterator for `rc`.
// go: NewRowContainerReader L2 (synchronous bounded chunk-prefetch worker + RAII Drop replacing runtime.SetFinalizer [M-GO])
pub fn new_row_container_reader(rc: &RowContainer) -> RowContainerReader {
    let mut reader = RowContainerReader {
        rc: rc.shallow_copy_with_new_mutex(),
        cancelled: Arc::new(AtomicBool::new(false)),
        channel: ReaderChannel::Sync {
            rx: None,
            worker: None,
        },
        row_channel_cap: 0,
        cur_chunk: None,
        next_row_idx: 0,
        current_row: None,
        err: None,
    };
    let tx = reader.initialize_channel();
    reader.start_worker(tx);
    reader.next();
    reader
}

/// Creates a `NoSteal`-safe async [`RowContainerReader`] that prefetches chunks via
/// `BlockingPool::try_spawn_blocking` / `spawn_blocking` and feeds a bounded
/// `tokio::sync::mpsc::channel`.
// glue: NoSteal-safe async constructor for RowContainerReader (spec §4 Part 4)
pub async fn new_row_container_reader_async(
    rc: &RowContainer,
    pool: Option<(BlockingPool, Handle)>,
) -> RowContainerReader {
    let row_channel_cap = compute_channel_cap(rc);
    let (tx, rx) = tokio_mpsc::channel::<Result<Arc<Chunk>, Error>>(PREFETCH_CHUNK_CAP);
    let cancelled = Arc::new(AtomicBool::new(false));
    let worker_rc = rc.shallow_copy_with_new_mutex();
    let worker_cancel = Arc::clone(&cancelled);
    let pool_and_handle = pool.or_else(|| rc.blocking_pool_and_handle());

    let job = move || {
        let num_chunks = worker_rc.num_chunks();
        for chk_idx in 0..num_chunks {
            if worker_cancel.load(Ordering::Acquire) {
                return;
            }
            match worker_rc.get_chunk(chk_idx) {
                Ok(chk) => {
                    // async-blocking-ok: runs inside BlockingPool::spawn_blocking closure, off the async worker
                    if tx.blocking_send(Ok(chk)).is_err() {
                        return;
                    }
                }
                Err(err) => {
                    // async-blocking-ok: runs inside BlockingPool::spawn_blocking closure, off the async worker
                    let _ = tx.blocking_send(Err(err));
                    return;
                }
            }
        }
    };

    let worker = match pool_and_handle {
        Some((bpool, handle)) => {
            match bpool.try_spawn_blocking(&handle, BlockingKind::Spill, job) {
                Ok(jh) => jh,
                Err(queued_job) => handle.spawn(async move {
                    let _ = bpool.spawn_blocking(BlockingKind::Spill, queued_job).await;
                }),
            }
        }
        None => tokio::task::spawn_blocking(job),
    };

    let mut reader = RowContainerReader {
        rc: rc.shallow_copy_with_new_mutex(),
        cancelled,
        channel: ReaderChannel::Async {
            rx: Some(rx),
            worker: Some(worker),
        },
        row_channel_cap,
        cur_chunk: None,
        next_row_idx: 0,
        current_row: None,
        err: None,
    };
    reader.next_async().await;
    reader
}

// glue: Go initializeChannel capacity formula
fn compute_channel_cap(rc: &RowContainer) -> usize {
    if rc.num_chunks() == 0 {
        1024
    } else {
        let assume_chunk_size = rc.num_rows_of_chunk(0);
        (2 * assume_chunk_size).max(1)
    }
}

impl RowContainerReader {
    // go: rowContainerReader.initializeChannel L2 (uses bounded 2-chunk sync_channel while computing Go's row capacity)
    fn initialize_channel(&mut self) -> mpsc::SyncSender<Result<Arc<Chunk>, Error>> {
        self.row_channel_cap = compute_channel_cap(&self.rc);
        let (tx, rx) = mpsc::sync_channel(PREFETCH_CHUNK_CAP);
        self.channel = ReaderChannel::Sync {
            rx: Some(rx),
            worker: None,
        };
        tx
    }

    // go: rowContainerReader.startWorker L2 (spawns chunk-prefetch worker thread; sends Err on get_chunk failure)
    fn start_worker(&mut self, tx: mpsc::SyncSender<Result<Arc<Chunk>, Error>>) {
        let worker_rc = self.rc.shallow_copy_with_new_mutex();
        let cancelled = Arc::clone(&self.cancelled);
        let handle = std::thread::spawn(move || {
            let num_chunks = worker_rc.num_chunks();
            for chk_idx in 0..num_chunks {
                if cancelled.load(Ordering::Acquire) {
                    return;
                }
                match worker_rc.get_chunk(chk_idx) {
                    Ok(chk) => {
                        if tx.send(Ok(chk)).is_err() {
                            return;
                        }
                    }
                    Err(err) => {
                        let _ = tx.send(Err(err));
                        return;
                    }
                }
            }
        });
        if let ReaderChannel::Sync { worker, .. } = &mut self.channel {
            *worker = Some(handle);
        }
    }

    // glue: pull next row from current chunk if available
    fn try_advance_in_cur_chunk(&mut self) -> bool {
        if let Some(chk) = &self.cur_chunk
            && self.next_row_idx < chk.num_rows()
        {
            let phys_idx = chk.get_row(self.next_row_idx).idx();
            self.next_row_idx += 1;
            self.current_row = Some(RowHandle::new(Arc::clone(chk), phys_idx));
            return true;
        }
        false
    }

    /// Next advances to the next Row and returns it (or `End()` when exhausted / on error).
    ///
    /// Note: callers inside a Tokio runtime using an async reader (`new_row_container_reader_async`)
    /// must call [`Self::next_async`] instead of `next()`, because `next()` invokes `blocking_recv`.
    // go: rowContainerReader.Next L2 (lends Row<'_> from cached RowHandle [M-ROW])
    #[allow(clippy::should_implement_trait)] // Go RowContainerReader.Next lends Row<'_> (cannot implement std::iter::Iterator)
    pub fn next(&mut self) -> Row<'_> {
        loop {
            if self.try_advance_in_cur_chunk() {
                return self.current();
            }
            #[expect(
                clippy::disallowed_methods,
                reason = "sync RowContainerReader::next; async callers use next_async"
            )]
            let next_msg = match &mut self.channel {
                ReaderChannel::Sync { rx, .. } => rx.as_ref().and_then(|r| r.recv().ok()),
                ReaderChannel::Async { rx, .. } => rx.as_mut().and_then(|r| r.blocking_recv()),
            };
            match next_msg {
                Some(Ok(chk)) => {
                    self.cur_chunk = Some(chk);
                    self.next_row_idx = 0;
                }
                Some(Err(err)) => {
                    self.err = Some(err);
                    self.cur_chunk = None;
                    self.current_row = None;
                    return self.end();
                }
                None => {
                    self.cur_chunk = None;
                    self.current_row = None;
                    return self.end();
                }
            }
        }
    }

    /// Async `NoSteal`-safe equivalent of [`Self::next`].
    ///
    /// Must only be called on a reader created via [`new_row_container_reader_async`]; calling it
    /// on a synchronous reader created via [`new_row_container_reader`] panics rather than
    /// blocking a Tokio worker thread on `std::sync::mpsc::Receiver::recv`.
    // glue: NoSteal-safe async Next (spec §4 Part 4)
    pub async fn next_async(&mut self) -> Row<'_> {
        loop {
            if self.try_advance_in_cur_chunk() {
                return self.current();
            }
            let next_msg = match &mut self.channel {
                ReaderChannel::Async { rx, .. } => match rx.as_mut() {
                    Some(r) => r.recv().await,
                    None => None,
                },
                ReaderChannel::Sync { .. } => {
                    unreachable!(
                        "RowContainerReader::next_async requires an async reader created via new_row_container_reader_async"
                    )
                }
            };
            match next_msg {
                Some(Ok(chk)) => {
                    self.cur_chunk = Some(chk);
                    self.next_row_idx = 0;
                }
                Some(Err(err)) => {
                    self.err = Some(err);
                    self.cur_chunk = None;
                    self.current_row = None;
                    return self.end();
                }
                None => {
                    self.cur_chunk = None;
                    self.current_row = None;
                    return self.end();
                }
            }
        }
    }

    /// Current returns the current Row (or `End()`).
    // go: rowContainerReader.Current L2 (lends Row<'_> from cached RowHandle [M-ROW])
    pub fn current(&self) -> Row<'_> {
        self.current_row
            .as_ref()
            .map_or_else(|| self.end(), RowHandle::row)
    }

    /// Returns the owned [`RowHandle`] of the current row, if any.
    // glue: owned RowHandle accessor
    pub fn current_handle(&self) -> Option<&RowHandle> {
        self.current_row.as_ref()
    }

    /// End returns the invalid end Row.
    // go: rowContainerReader.End L1
    pub fn end(&self) -> Row<'static> {
        Row::default()
    }

    /// Error returns the error recorded during iteration, if any.
    // go: rowContainerReader.Error L1
    pub fn error(&self) -> Option<&Error> {
        self.err.as_ref()
    }

    /// Close stops the prefetch worker and waits for it to exit (for sync mode) or detaches after
    /// dropping the channel receiver so the background task exits immediately (for async mode).
    // go: rowContainerReader.Close L2 (drops channel receiver before joining worker so full channel never deadlocks)
    pub fn close(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        self.cur_chunk = None;
        self.current_row = None;
        match &mut self.channel {
            ReaderChannel::Sync { rx, worker } => {
                // Drop receiver FIRST so a worker blocked in `tx.send(...)` wakes immediately.
                rx.take();
                if let Some(h) = worker.take() {
                    let _ = h.join();
                }
            }
            ReaderChannel::Async { rx, worker } => {
                // Drop receiver FIRST so a blocking task in `tx.blocking_send(...)` wakes immediately.
                rx.take();
                if let Some(h) = worker.take() {
                    h.abort();
                }
            }
        }
    }

    /// Deterministically cancels and awaits the async prefetch worker task.
    // glue: deterministic async Close companion
    pub async fn close_async(&mut self) {
        self.cancelled.store(true, Ordering::Release);
        self.cur_chunk = None;
        self.current_row = None;
        match &mut self.channel {
            ReaderChannel::Async { rx, worker } => {
                rx.take();
                if let Some(h) = worker.take() {
                    let _ = h.await;
                }
            }
            ReaderChannel::Sync { rx, worker } => {
                rx.take();
                if let Some(h) = worker.take() {
                    let _ = tokio::task::spawn_blocking(move || {
                        let _ = h.join();
                    })
                    .await;
                }
            }
        }
    }
}
