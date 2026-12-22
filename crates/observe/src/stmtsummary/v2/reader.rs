//! go-file: pkg/util/stmtsummary/v2/reader.go
//!
//! Persistent statements summary v2 readers (`D14.3` Part 2, Slice V2-3):
//! - [`MemReader`]: reads the active in-memory window + evicted aggregation bucket without
//!   mutating live records.
//! - [`HistoryReader`]: discovers rotated JSONL files, prunes by time range (preserving Go
//!   `newStmtFiles` prefix matching as `go-bug-kept`, fixing FD leak on pruned files, and
//!   handling absolute paths + same-millisecond `-<seq>` backup suffixes in `parse_end_ts`),
//!   and streams rows through a 4-role async/blocking concurrent scan/parse pipeline with
//!   non-blocking `Drop` and graceful `close_async()`.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, Seek, SeekFrom};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use parking_lot::{Condvar, Mutex};
use serde::Deserialize;
use tidb_base::Error;
use tidb_base::gostd::time::{self as gotime, Location};
use tidb_types::datum::{Datum, new_datum};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::StmtSummary;
use super::column::{ColumnFactory, ColumnInfo, ColumnRecordView, make_column_factories};
use super::record::{EmptyStruct, StmtRecord};

const MAX_LINE_SIZE: usize = 1_073_741_824; // 1 GiB
const BATCH_SCAN_SIZE: usize = 64;
const MAX_HISTORY_WORKERS: usize = 8;

/// StmtTimeRange is the time range type used in the stmtsummary package (`[Begin, End)`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StmtTimeRange {
    pub begin: i64,
    pub end: i64,
}

/// Bounded MPMC blocking queue with cancellation support (zero extra crate dependencies).
struct QueueInner<T> {
    buf: VecDeque<T>,
    cap: usize,
    closed: bool,
}

struct BoundedMpmcQueue<T> {
    inner: Mutex<QueueInner<T>>,
    not_empty: Condvar,
    not_full: Condvar,
    cancel: Arc<AtomicBool>,
}

impl<T> BoundedMpmcQueue<T> {
    // glue: create bounded MPMC queue shared between scan and parse workers
    fn new(cap: usize, cancel: Arc<AtomicBool>) -> Self {
        Self {
            inner: Mutex::new(QueueInner {
                buf: VecDeque::with_capacity(cap.max(1)),
                cap: cap.max(1),
                closed: false,
            }),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
            cancel,
        }
    }

    // glue: create pre-populated closed queue from an owned Vec (non-blocking)
    fn from_vec(items: Vec<T>, cancel: Arc<AtomicBool>) -> Self {
        let cap = items.len().max(1);
        Self {
            inner: Mutex::new(QueueInner {
                buf: VecDeque::from(items),
                cap,
                closed: true,
            }),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
            cancel,
        }
    }

    // glue: push an item, blocking while full until space opens or queue closes/cancels
    fn push(&self, item: T) -> bool {
        let mut g = self.inner.lock();
        while g.buf.len() >= g.cap && !g.closed && !self.cancel.load(Ordering::SeqCst) {
            #[expect(
                clippy::disallowed_methods,
                reason = "called exclusively inside tokio::task::spawn_blocking history worker threads"
            )]
            self.not_full.wait(&mut g);
        }
        if g.closed || self.cancel.load(Ordering::SeqCst) {
            return false;
        }
        g.buf.push_back(item);
        self.not_empty.notify_one();
        true
    }

    // glue: pop an item, blocking while empty until an item arrives or queue closes/cancels
    fn pop(&self) -> Option<T> {
        let mut g = self.inner.lock();
        while g.buf.is_empty() && !g.closed && !self.cancel.load(Ordering::SeqCst) {
            #[expect(
                clippy::disallowed_methods,
                reason = "called exclusively inside tokio::task::spawn_blocking history worker threads"
            )]
            self.not_empty.wait(&mut g);
        }
        if self.cancel.load(Ordering::SeqCst) {
            return None;
        }
        let item = g.buf.pop_front()?;
        self.not_full.notify_one();
        Some(item)
    }

    // glue: close queue for further pushes and wake all waiters
    fn close(&self) {
        let mut g = self.inner.lock();
        g.closed = true;
        self.not_empty.notify_all();
        self.not_full.notify_all();
    }

    // glue: cancel and wake all blocked producers and consumers immediately
    fn cancel_all(&self) {
        self.cancel.store(true, Ordering::SeqCst);
        let mut g = self.inner.lock();
        g.closed = true;
        g.buf.clear();
        self.not_empty.notify_all();
        self.not_full.notify_all();
    }
}

/// MemReader is used to read the current window's data maintained in memory by [`StmtSummary`].
pub struct MemReader {
    s: Option<Arc<StmtSummary>>,
    instance_addr: String,
    time_location: Arc<Location>,
    column_factories: Vec<ColumnFactory>,
    checker: StmtChecker,
}

/// NewMemReader creates a [`MemReader`] from [`StmtSummary`] and query parameters.
///
/// Validates column factories upfront so uncollected N10 RU columns fail before `Open`.
// go: NewMemReader L2 (returns Result for N10 uncollected column boundary check before Open)
#[allow(clippy::too_many_arguments)]
pub fn new_mem_reader(
    s: Option<Arc<StmtSummary>>,
    columns: &[&str],
    instance_addr: String,
    time_location: Arc<Location>,
    user: Option<String>,
    has_process_priv: bool,
    digests: Option<HashSet<String>>,
    time_ranges: Vec<StmtTimeRange>,
) -> Result<MemReader, Error> {
    let column_factories = make_column_factories(columns)?;
    Ok(MemReader {
        s,
        instance_addr,
        time_location,
        column_factories,
        checker: StmtChecker {
            user,
            has_process_priv,
            digests,
            time_ranges,
        },
    })
}

impl MemReader {
    /// Rows returns rows converted from the current window's data maintained in memory by
    /// [`StmtSummary`]. All evicted data is aggregated into a single row appended at the end.
    // go: MemReader.Rows L1
    pub fn rows(&self) -> Vec<Vec<Datum>> {
        let Some(s) = &self.s else {
            return Vec::new();
        };
        let end = s.now().unix();
        let (begin, records, evicted) = s.snapshot_window();
        let begin_ts = begin.unix();
        if !self.checker.is_time_valid(begin_ts, end) {
            return Vec::new();
        }

        let mut rows = Vec::with_capacity(records.len() + 1);
        for rec_arc in records {
            let rec = rec_arc.lock();
            if !self.checker.is_digest_valid(&rec.digest) {
                continue;
            }
            if !self.checker.has_privilege(&rec.auth_users) {
                continue;
            }
            let view = ColumnRecordView::with_window(&rec, begin_ts, end);
            let mut row = Vec::with_capacity(self.column_factories.len());
            for factory in &self.column_factories {
                row.push(new_datum(factory(self, view)));
            }
            rows.push(row);
        }

        if self.checker.digests.is_none() {
            let other = evicted.other.lock();
            if other.exec_count > 0 && self.checker.has_privilege(&other.auth_users) {
                let view = ColumnRecordView::with_window(&other, begin_ts, end);
                let mut row = Vec::with_capacity(self.column_factories.len());
                for factory in &self.column_factories {
                    row.push(new_datum(factory(self, view)));
                }
                rows.push(row);
            }
        }
        rows
    }
}

impl ColumnInfo for MemReader {
    // go: MemReader.getInstanceAddr L1
    fn get_instance_addr(&self) -> &str {
        &self.instance_addr
    }

    // go: MemReader.getTimeLocation L1
    fn get_time_location(&self) -> &Arc<Location> {
        &self.time_location
    }
}

/// HistoryReader is used to read statement summary records persisted to disk files.
pub struct HistoryReader {
    cancel: Arc<AtomicBool>,
    files_q: Arc<BoundedMpmcQueue<StmtFile>>,
    lines_q: Arc<BoundedMpmcQueue<Vec<Vec<u8>>>>,
    rows_rx: Option<mpsc::Receiver<Vec<Vec<Datum>>>>,
    err_slot: Arc<Mutex<Option<Error>>>,
    mgr_handle: Option<JoinHandle<()>>,
}

/// NewHistoryReader creates a [`HistoryReader`] that discovers matching statement summary files
/// on a blocking thread and spawns the concurrent scan/parse pipeline.
// go: NewHistoryReader L2 (async constructor running file discovery on spawn_blocking and clamping worker count to 2..=8)
#[allow(clippy::too_many_arguments)]
pub async fn new_history_reader(
    columns: &[&str],
    instance_addr: String,
    time_location: Arc<Location>,
    user: Option<String>,
    has_process_priv: bool,
    digests: Option<HashSet<String>>,
    time_ranges: Vec<StmtTimeRange>,
    concurrent: usize,
) -> Result<HistoryReader, Error> {
    let column_factories = Arc::new(make_column_factories(columns)?);
    let cancel = Arc::new(AtomicBool::new(false));
    let cancel_for_files = Arc::clone(&cancel);
    let tr_for_files = time_ranges.clone();
    let files =
        tokio::task::spawn_blocking(move || new_stmt_files(&cancel_for_files, &tr_for_files))
            .await
            .map_err(|e| {
                Error::plain(format!("stmtsummary history file scan join error: {e}"))
            })??;

    let workers = concurrent.clamp(2, MAX_HISTORY_WORKERS);
    let checker = Arc::new(StmtChecker {
        user,
        has_process_priv,
        digests,
        time_ranges,
    });
    let files_q = Arc::new(BoundedMpmcQueue::from_vec(files.files, Arc::clone(&cancel)));
    let lines_q = Arc::new(BoundedMpmcQueue::new(workers, Arc::clone(&cancel)));
    let err_slot = Arc::new(Mutex::new(None));
    let (rows_tx, rows_rx) = mpsc::channel(workers);

    let mgr_handle = tokio::spawn(HistoryReader::schedule_tasks(
        workers,
        Arc::clone(&cancel),
        Arc::clone(&files_q),
        Arc::clone(&lines_q),
        rows_tx,
        Arc::clone(&err_slot),
        instance_addr,
        time_location,
        checker,
        column_factories,
    ));

    Ok(HistoryReader {
        cancel,
        files_q,
        lines_q,
        rows_rx: Some(rows_rx),
        err_slot,
        mgr_handle: Some(mgr_handle),
    })
}

impl HistoryReader {
    // glue: pop first recorded pipeline error if any
    fn take_err(&self) -> Option<Error> {
        self.err_slot.lock().take()
    }

    /// Returns the next batch of rows from persisted files, or `Ok(None)` on completion.
    // go: HistoryReader.Rows L2 (async Tokio mpsc receiver returning Option<Vec<Vec<Datum>>>)
    pub async fn rows_async(&mut self) -> Result<Option<Vec<Vec<Datum>>>, Error> {
        loop {
            if let Some(err) = self.take_err() {
                return Err(err);
            }
            let Some(rx) = self.rows_rx.as_mut() else {
                return Ok(None);
            };
            match rx.recv().await {
                Some(rows) => {
                    if let Some(err) = self.take_err() {
                        return Err(err);
                    }
                    if rows.is_empty() {
                        continue;
                    }
                    return Ok(Some(rows));
                }
                None => {
                    if let Some(err) = self.take_err() {
                        return Err(err);
                    }
                    return Ok(None);
                }
            }
        }
    }

    /// Cancels all in-flight scan/parse workers, drops the row receiver to unblock senders, and
    /// awaits completion so all file descriptors are released deterministically.
    // go: HistoryReader.Close L2 (async cancellation and JoinHandle drain; Drop is non-blocking)
    pub async fn close_async(&mut self) -> Result<(), Error> {
        self.cancel.store(true, Ordering::SeqCst);
        self.files_q.cancel_all();
        self.lines_q.cancel_all();
        // Drop rows_rx first so any parse worker blocked on rows_tx.blocking_send wakes immediately.
        let _ = self.rows_rx.take();
        if let Some(handle) = self.mgr_handle.take() {
            let _ = handle.await;
        }
        Ok(())
    }

    /// Test helper: constructs a [`HistoryReader`] that yields an optional `initial_batch` from
    /// `rows_async()` and then surfaces `err` from its shared error slot (simulating a mid-stream
    /// `StmtScanWorker` read failure). Deterministic under a single-threaded Tokio runtime.
    #[cfg(test)]
    pub(crate) fn from_test_read_error(initial_batch: Option<Vec<Vec<Datum>>>, err: Error) -> Self {
        let cancel = Arc::new(AtomicBool::new(false));
        let files_q = Arc::new(BoundedMpmcQueue::new(1, Arc::clone(&cancel)));
        let lines_q = Arc::new(BoundedMpmcQueue::new(1, Arc::clone(&cancel)));
        let err_slot = Arc::new(Mutex::new(None));
        let (rows_tx, rows_rx) = mpsc::channel(1);
        let has_initial = initial_batch.is_some();
        if let Some(batch) = initial_batch {
            let _ = rows_tx.try_send(batch);
        }
        let err_slot_task = Arc::clone(&err_slot);
        let mgr_handle = tokio::spawn(async move {
            if has_initial {
                // Blocks until the first batch is consumed by rows_async(), then publishes err.
                if rows_tx.send(Vec::new()).await.is_err() {
                    return;
                }
            }
            *err_slot_task.lock() = Some(err);
            drop(rows_tx);
        });
        Self {
            cancel,
            files_q,
            lines_q,
            rows_rx: Some(rows_rx),
            err_slot,
            mgr_handle: Some(mgr_handle),
        }
    }

    /// Test helper: returns whether `close_async()` has drained and closed this reader.
    #[cfg(test)]
    pub(crate) fn is_closed_for_test(&self) -> bool {
        self.cancel.load(Ordering::SeqCst) && self.rows_rx.is_none() && self.mgr_handle.is_none()
    }

    /// 4-role concurrent pipeline: `workers / 2` blocking tasks scan files then switch to
    /// parsing, `workers - workers / 2` blocking tasks parse lines, while the manager closes
    /// queues in order and monitors errors/cancellation.
    // go: HistoryReader.scheduleTasks L2 (Tokio spawn_blocking worker pool with BoundedMpmcQueue; StmtFile ownership moved to scan workers)
    #[allow(clippy::too_many_arguments)]
    async fn schedule_tasks(
        workers: usize,
        cancel: Arc<AtomicBool>,
        files_q: Arc<BoundedMpmcQueue<StmtFile>>,
        lines_q: Arc<BoundedMpmcQueue<Vec<Vec<u8>>>>,
        rows_tx: mpsc::Sender<Vec<Vec<Datum>>>,
        err_slot: Arc<Mutex<Option<Error>>>,
        instance_addr: String,
        time_location: Arc<Location>,
        checker: Arc<StmtChecker>,
        column_factories: Arc<Vec<ColumnFactory>>,
    ) {
        if files_q.inner.lock().buf.is_empty() {
            drop(rows_tx);
            return;
        }

        let scan_count = (workers / 2).max(1);
        let scan_remaining = Arc::new(AtomicUsize::new(scan_count));
        let mut handles = Vec::with_capacity(workers);

        // Half of workers scan files first, then become parse workers once all files are scanned.
        for _ in 0..scan_count {
            let scan_worker = StmtScanWorker {
                cancel: Arc::clone(&cancel),
                batch_size: BATCH_SCAN_SIZE,
                checker: Arc::clone(&checker),
                files_q: Arc::clone(&files_q),
                lines_q: Arc::clone(&lines_q),
            };
            let parse_worker = StmtParseWorker {
                cancel: Arc::clone(&cancel),
                instance_addr: instance_addr.clone(),
                time_location: Arc::clone(&time_location),
                checker: Arc::clone(&checker),
                column_factories: Arc::clone(&column_factories),
            };
            let fq = Arc::clone(&files_q);
            let lq = Arc::clone(&lines_q);
            let tx = rows_tx.clone();
            let err_s = Arc::clone(&err_slot);
            let rem = Arc::clone(&scan_remaining);
            handles.push(tokio::task::spawn_blocking(move || {
                scan_worker.run(&fq, &lq, &err_s);
                if rem.fetch_sub(1, Ordering::AcqRel) == 1 {
                    lq.close();
                }
                parse_worker.run(&lq, &tx, &err_s);
            }));
        }

        // Remaining workers parse lines directly.
        for _ in scan_count..workers {
            let parse_worker = StmtParseWorker {
                cancel: Arc::clone(&cancel),
                instance_addr: instance_addr.clone(),
                time_location: Arc::clone(&time_location),
                checker: Arc::clone(&checker),
                column_factories: Arc::clone(&column_factories),
            };
            let lq = Arc::clone(&lines_q);
            let tx = rows_tx.clone();
            let err_s = Arc::clone(&err_slot);
            handles.push(tokio::task::spawn_blocking(move || {
                parse_worker.run(&lq, &tx, &err_s);
            }));
        }

        // Drop the manager's sender copy so `rows_rx` sees EOF as soon as all workers finish.
        drop(rows_tx);

        for h in handles {
            let _ = h.await;
        }
    }
}

impl Drop for HistoryReader {
    // glue: non-blocking Drop cancellation (never joins blocking tasks on async thread)
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::SeqCst);
        self.files_q.cancel_all();
        self.lines_q.cancel_all();
        let _ = self.rows_rx.take();
    }
}

struct StmtChecker {
    user: Option<String>,
    has_process_priv: bool,
    digests: Option<HashSet<String>>,
    time_ranges: Vec<StmtTimeRange>,
}

impl StmtChecker {
    // go: stmtChecker.hasPrivilege L1
    fn has_privilege(&self, auth_users: &BTreeMap<String, EmptyStruct>) -> bool {
        if let Some(user) = &self.user
            && !self.has_process_priv
        {
            if auth_users.is_empty() {
                return false;
            }
            return auth_users.contains_key(user);
        }
        true
    }

    // go: stmtChecker.isDigestValid L1
    fn is_digest_valid(&self, digest: &str) -> bool {
        match &self.digests {
            None => true,
            Some(set) => set.contains(digest),
        }
    }

    // go: stmtChecker.isTimeValid L1
    fn is_time_valid(&self, begin: i64, end: i64) -> bool {
        if self.time_ranges.is_empty() {
            return true;
        }
        for tr in &self.time_ranges {
            if time_range_overlap(begin, end, tr.begin, tr.end) {
                return true;
            }
        }
        false
    }

    // go: stmtChecker.needStop L1
    fn need_stop(&self, cur_begin: i64) -> bool {
        if self.time_ranges.is_empty() {
            return false;
        }
        let mut stop = true;
        for tr in &self.time_ranges {
            if tr.end == 0 || tr.end >= cur_begin {
                stop = false;
            }
        }
        stop
    }
}

#[derive(Default, Deserialize)]
struct StmtTinyRecord {
    #[serde(default)]
    begin: i64,
    #[serde(default)]
    _end: i64,
}

struct StmtFile {
    file: Option<File>,
    #[cfg(test)]
    path: String,
    begin: i64,
    end: i64,
}

/// Opens a statement summary log file, parses its first valid record's `begin` timestamp (then
/// seeks back to offset 0), and parses its rotated filename `end` timestamp.
// go: openStmtFile L1
fn open_stmt_file(path: &str) -> Result<StmtFile, Error> {
    let mut file = OpenOptions::new()
        .read(true)
        .open(path)
        .map_err(|e| Error::plain(e.to_string()))?;
    let begin = match parse_begin_ts_and_reseek(&mut file) {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => 0,
        Err(e) => return Err(Error::plain(e.to_string())),
    };
    let end = parse_end_ts(path)?;
    Ok(StmtFile {
        file: Some(file),
        #[cfg(test)]
        path: path.to_owned(),
        begin,
        end,
    })
}

/// Scans forward from offset 0 ignoring malformed lines until a valid JSON record yields `begin`,
/// then re-seeks to offset 0. Returns `UnexpectedEof` on an empty or all-corrupt file.
// go: parseBeginTsAndReseek L1
fn parse_begin_ts_and_reseek(file: &mut File) -> io::Result<i64> {
    file.seek(SeekFrom::Start(0))?;
    let mut reader = BufReader::new(&mut *file);
    let record = loop {
        let Some(line) = read_line(&mut reader)? else {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "EOF"));
        };
        if let Ok(rec) = serde_json::from_slice::<StmtTinyRecord>(&line) {
            break rec;
        }
    };
    drop(reader);
    file.seek(SeekFrom::Start(0))?;
    Ok(record.begin)
}

/// Parses the local-time rotation timestamp (`YYYY-MM-DDTHH-MM-SS.mmm`, optionally followed by
/// same-millisecond `-<seq>` collision suffix) from a rotated statement summary filename.
///
/// Uses basename parsing so rotated files under directory-qualified paths can still be pruned by
/// end timestamp, while falling back to `Ok(0)` if parsing fails whenever Go's own full-path
/// `HasPrefix(Base(file), full_prefix + "-")` check would not match (e.g. a sibling
/// `tidb-statements-backup.log` under `/var/log/tidb-statements.log`), so SQL results stay
/// identical to Go v8.5.8.
// go: parseEndTs L2 (basename timestamp parsing for pruning + RotatingFileSink -<seq> suffix; falls back to 0 when Go's full-prefix check does not match)
fn parse_end_ts(file_path: &str) -> Result<i64, Error> {
    let cfg_filename = tidb_base::config::get_global_config()
        .instance
        .stmt_summary_filename
        .clone();
    let cfg_full_ext = go_filepath_ext(&cfg_filename);
    let full_prefix = &cfg_filename[..cfg_filename.len() - cfg_full_ext.len()];

    let cfg_base = go_filepath_base(&cfg_filename);
    let cfg_ext = go_filepath_ext(cfg_base);
    let base_prefix = &cfg_base[..cfg_base.len() - cfg_ext.len()];

    let base = go_filepath_base(file_path);
    let ext = go_filepath_ext(base);
    let stem = &base[..base.len() - ext.len()];

    let go_matches = stem.starts_with(&format!("{full_prefix}-"));
    let dash_prefix = format!("{base_prefix}-");
    if let Some(time_str) = stem.strip_prefix(&dash_prefix) {
        return match parse_lumberjack_local_ts(time_str) {
            Ok(end) => Ok(end.unix()),
            Err(err) if go_matches => Err(err),
            Err(_) => Ok(0),
        };
    }
    Ok(0)
}

// glue: parse lumberjack local backup timestamp `YYYY-MM-DDTHH-MM-SS.mmm` with optional `-<seq>`
fn parse_lumberjack_local_ts(s: &str) -> Result<gotime::Time, Error> {
    let b = s.as_bytes();
    if b.len() < 23 {
        return Err(Error::plain(format!(
            "parsing time {s:?} as \"2006-01-02T15-04-05.000\": too short"
        )));
    }
    if b[4] != b'-'
        || b[7] != b'-'
        || b[10] != b'T'
        || b[13] != b'-'
        || b[16] != b'-'
        || b[19] != b'.'
    {
        return Err(Error::plain(format!(
            "parsing time {s:?} as \"2006-01-02T15-04-05.000\": invalid layout"
        )));
    }
    if b.len() > 23 && (b[23] != b'-' || b.len() == 24 || !b[24..].iter().all(u8::is_ascii_digit)) {
        return Err(Error::plain(format!(
            "parsing time {s:?} as \"2006-01-02T15-04-05.000\": invalid trailing suffix"
        )));
    }
    let parse_u = |slice: &str| -> Result<i64, Error> {
        slice
            .parse::<i64>()
            .map_err(|e| Error::plain(format!("parsing time {s:?}: {e}")))
    };
    let year = parse_u(&s[0..4])?;
    let month = parse_u(&s[5..7])?;
    let day = parse_u(&s[8..10])?;
    let hour = parse_u(&s[11..13])?;
    let min = parse_u(&s[14..16])?;
    let sec = parse_u(&s[17..19])?;
    let ms = parse_u(&s[20..23])?;

    if !(1..=12).contains(&month)
        || !(1..=31).contains(&day)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&min)
        || !(0..=59).contains(&sec)
        || !(0..=999).contains(&ms)
    {
        return Err(Error::plain(format!(
            "parsing time {s:?}: component out of range"
        )));
    }
    let loc = gotime::local();
    let t = gotime::date(year, month, day, hour, min, sec, ms * 1_000_000, &loc);
    // Reject rolled-over calendar dates such as Feb 30.
    let (ty, tm, td) = t.date();
    if ty != year || tm != month || td != day {
        return Err(Error::plain(format!(
            "parsing time {s:?}: invalid calendar date"
        )));
    }
    Ok(t)
}

// glue: Go filepath.Ext semantics (including dotfiles and trailing dots)
fn go_filepath_ext(path: &str) -> &str {
    let bytes = path.as_bytes();
    for i in (0..bytes.len()).rev() {
        if bytes[i] == b'/' {
            break;
        }
        if bytes[i] == b'.' {
            return &path[i..];
        }
    }
    ""
}

// glue: Go filepath.Base semantics
fn go_filepath_base(path: &str) -> &str {
    let trimmed = path.trim_end_matches('/');
    if trimmed.is_empty() {
        return if path.is_empty() { "." } else { "/" };
    }
    match trimmed.rfind('/') {
        Some(idx) => &trimmed[idx + 1..],
        None => trimmed,
    }
}

// glue: Go filepath.Dir semantics
fn go_filepath_dir(path: &str) -> String {
    let Some(idx) = path.rfind('/') else {
        return ".".to_owned();
    };
    let head = path[..idx].trim_end_matches('/');
    if head.is_empty() {
        "/".to_owned()
    } else {
        head.to_owned()
    }
}

// glue: Go filepath.Join(dir, name) semantics (cleaning leading `.` so `./x.log` preserves Go go-bug-kept prefix match)
fn go_filepath_join(dir: &str, name: &str) -> String {
    if dir == "." || dir.is_empty() {
        name.to_owned()
    } else if dir == "/" {
        format!("/{name}")
    } else {
        format!("{}/{name}", dir.trim_end_matches('/'))
    }
}

impl StmtFile {
    // go: stmtFile.close L1
    fn close(&mut self) {
        let _ = self.file.take();
    }
}

struct StmtFiles {
    files: Vec<StmtFile>,
}

/// Discovers statement summary files in `filepath.Dir(StmtSummaryFilename)`, filters by Go's
/// exact `HasPrefix(filepath.Join(dir, name), prefix)` rule (`go-bug-kept`), prunes by
/// `time_ranges` (immediately closing non-overlapping files to avoid Go's FD leak), and sorts
/// ascending by `begin`.
// go: newStmtFiles L2 (preserves Go prefix match go-bug-kept; immediately closes pruned files to prevent FD leak)
fn new_stmt_files(cancel: &AtomicBool, time_ranges: &[StmtTimeRange]) -> Result<StmtFiles, Error> {
    let filename = tidb_base::config::get_global_config()
        .instance
        .stmt_summary_filename
        .clone();
    let ext = go_filepath_ext(&filename);
    let prefix = &filename[..filename.len() - ext.len()];

    let dir = go_filepath_dir(&filename);
    let entries = std::fs::read_dir(&dir).map_err(|e| Error::plain(e.to_string()))?;

    let mut files: Vec<StmtFile> = Vec::new();
    for entry_res in entries {
        let entry = match entry_res {
            Ok(e) => e,
            Err(e) => {
                let mut sf = StmtFiles { files };
                sf.close();
                return Err(Error::plain(e.to_string()));
            }
        };
        let is_dir = entry.file_type().map(|ft| ft.is_dir()).unwrap_or(false);
        if is_dir {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        let path = go_filepath_join(&dir, &name);
        if !path.starts_with(prefix) {
            continue;
        }
        if is_ctx_done(cancel) {
            let mut sf = StmtFiles { files };
            sf.close();
            return Err(Error::plain("context canceled"));
        }
        let mut file = match open_stmt_file(&path) {
            Ok(f) => f,
            Err(err) => {
                let err_str = err.to_string();
                tidb_base::log_warn!(
                    "failed to open or parse statements file",
                    "error" => err_str.as_str(),
                    "path" => path.as_str(),
                );
                continue;
            }
        };
        if time_ranges.is_empty() {
            files.push(file);
            continue;
        }
        let overlaps = time_ranges
            .iter()
            .any(|tr| time_range_overlap(file.begin, file.end, tr.begin, tr.end));
        if overlaps {
            files.push(file);
        } else {
            file.close();
        }
    }

    files.sort_by_key(|f| f.begin);
    Ok(StmtFiles { files })
}

impl StmtFiles {
    // go: stmtFiles.close L1
    fn close(&mut self) {
        for f in &mut self.files {
            f.close();
        }
        self.files.clear();
    }
}

struct StmtScanWorker {
    cancel: Arc<AtomicBool>,
    batch_size: usize,
    checker: Arc<StmtChecker>,
    files_q: Arc<BoundedMpmcQueue<StmtFile>>,
    lines_q: Arc<BoundedMpmcQueue<Vec<Vec<u8>>>>,
}

impl StmtScanWorker {
    // go: stmtScanWorker.run L1
    fn run(
        &self,
        file_q: &BoundedMpmcQueue<StmtFile>,
        lines_q: &BoundedMpmcQueue<Vec<Vec<u8>>>,
        err_slot: &Mutex<Option<Error>>,
    ) {
        while let Some(mut stmt_file) = file_q.pop() {
            if is_ctx_done(&self.cancel) {
                stmt_file.close();
                return;
            }
            if let Some(file) = stmt_file.file.take() {
                self.handle_file(file, lines_q, err_slot);
            }
        }
    }

    // go: stmtScanWorker.handleFile L1
    fn handle_file(
        &self,
        file: File,
        lines_q: &BoundedMpmcQueue<Vec<Vec<u8>>>,
        err_slot: &Mutex<Option<Error>>,
    ) {
        let mut reader = BufReader::new(file);
        loop {
            if is_ctx_done(&self.cancel) {
                return;
            }
            match self.readlines(&mut reader) {
                Ok(Some(lines)) => self.put_lines(lines, lines_q),
                Ok(None) => return,
                Err(err) => {
                    self.put_err(Error::plain(err.to_string()), err_slot);
                    return;
                }
            }
        }
    }

    // go: stmtScanWorker.putErr L2 (stores first error in shared slot and cancels queues)
    fn put_err(&self, err: Error, err_slot: &Mutex<Option<Error>>) {
        let mut guard = err_slot.lock();
        if guard.is_none() {
            *guard = Some(err);
        }
        drop(guard);
        self.files_q.cancel_all();
        self.lines_q.cancel_all();
    }

    // go: stmtScanWorker.putLines L1
    fn put_lines(&self, lines: Vec<Vec<u8>>, lines_q: &BoundedMpmcQueue<Vec<Vec<u8>>>) {
        let _ = lines_q.push(lines);
    }

    // go: stmtScanWorker.readlines L1
    fn readlines<R: BufRead>(&self, reader: &mut R) -> io::Result<Option<Vec<Vec<u8>>>> {
        let (first_line, record) = loop {
            let Some(line) = read_line(reader)? else {
                return Ok(None);
            };
            if let Ok(rec) = self.parse(&line) {
                break (line, rec);
            }
        };

        if self.need_stop(&record) {
            // Remaining lines in this file are strictly later than requested time ranges.
            return Ok(None);
        }

        let mut lines = Vec::with_capacity(self.batch_size);
        lines.push(first_line);

        let more = read_lines(reader, self.batch_size.saturating_sub(1))?;
        lines.extend(more);
        Ok(Some(lines))
    }

    // go: stmtScanWorker.parse L1
    fn parse(&self, raw: &[u8]) -> Result<StmtTinyRecord, serde_json::Error> {
        serde_json::from_slice(raw)
    }

    // go: stmtScanWorker.needStop L1
    fn need_stop(&self, record: &StmtTinyRecord) -> bool {
        self.checker.need_stop(record.begin)
    }
}

struct StmtParseWorker {
    cancel: Arc<AtomicBool>,
    instance_addr: String,
    time_location: Arc<Location>,
    checker: Arc<StmtChecker>,
    column_factories: Arc<Vec<ColumnFactory>>,
}

impl StmtParseWorker {
    // go: stmtParseWorker.run L1
    fn run(
        &self,
        lines_q: &BoundedMpmcQueue<Vec<Vec<u8>>>,
        rows_tx: &mpsc::Sender<Vec<Vec<Datum>>>,
        _err_slot: &Mutex<Option<Error>>,
    ) {
        while let Some(lines) = lines_q.pop() {
            if is_ctx_done(&self.cancel) {
                return;
            }
            self.handle_lines(lines, rows_tx);
        }
    }

    // go: stmtParseWorker.handleLines L1
    fn handle_lines(&self, lines: Vec<Vec<u8>>, rows_tx: &mpsc::Sender<Vec<Vec<Datum>>>) {
        if lines.is_empty() {
            return;
        }
        let mut rows = Vec::with_capacity(lines.len());
        for line in lines {
            let Ok(record) = self.parse(&line) else {
                // ignore invalid lines
                continue;
            };
            if self.need_stop(&record) {
                break;
            }
            if !self.match_conds(&record) {
                continue;
            }
            rows.push(self.build_row(&record));
        }
        if !rows.is_empty() {
            self.put_rows(rows, rows_tx);
        }
    }

    // go: stmtParseWorker.putRows L2 (blocking_send on bounded Tokio mpsc; receiver drop wakes immediately)
    fn put_rows(&self, rows: Vec<Vec<Datum>>, rows_tx: &mpsc::Sender<Vec<Vec<Datum>>>) {
        if is_ctx_done(&self.cancel) {
            return;
        }
        let _ = rows_tx.blocking_send(rows);
    }

    // go: stmtParseWorker.parse L1
    fn parse(&self, raw: &[u8]) -> Result<StmtRecord, serde_json::Error> {
        serde_json::from_slice(raw)
    }

    // go: stmtParseWorker.needStop L1
    fn need_stop(&self, record: &StmtRecord) -> bool {
        self.checker.need_stop(record.begin)
    }

    // go: stmtParseWorker.matchConds L1
    fn match_conds(&self, record: &StmtRecord) -> bool {
        if !self.checker.is_time_valid(record.begin, record.end) {
            return false;
        }
        if !self.checker.is_digest_valid(&record.digest) {
            return false;
        }
        if !self.checker.has_privilege(&record.auth_users) {
            return false;
        }
        true
    }

    // go: stmtParseWorker.buildRow L1
    fn build_row(&self, record: &StmtRecord) -> Vec<Datum> {
        let view = ColumnRecordView::from_record(record);
        let mut row = Vec::with_capacity(self.column_factories.len());
        for factory in self.column_factories.iter() {
            row.push(new_datum(factory(self, view)));
        }
        row
    }
}

impl ColumnInfo for StmtParseWorker {
    // go: stmtParseWorker.getInstanceAddr L1
    fn get_instance_addr(&self) -> &str {
        &self.instance_addr
    }

    // go: stmtParseWorker.getTimeLocation L1
    fn get_time_location(&self) -> &Arc<Location> {
        &self.time_location
    }
}

// go: isCtxDone L1
fn is_ctx_done(cancel: &AtomicBool) -> bool {
    cancel.load(Ordering::SeqCst)
}

/// Reads a single raw byte line (stripping trailing `\n` and optional `\r`) with Go's 1 GiB
/// `maxLineSize` limit (`pkg/util/util.go:226-253`). Returns `Ok(None)` at true EOF.
// go: readLine L1
fn read_line<R: BufRead>(reader: &mut R) -> io::Result<Option<Vec<u8>>> {
    read_line_with_limit(reader, MAX_LINE_SIZE)
}

// glue: parameterized core of read_line allowing small-limit unit testing
fn read_line_with_limit<R: BufRead>(reader: &mut R, max_len: usize) -> io::Result<Option<Vec<u8>>> {
    let mut out = Vec::new();
    let mut any_read = false;
    loop {
        let buf = match reader.fill_buf() {
            Ok(b) => b,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        if buf.is_empty() {
            if !any_read {
                return Ok(None);
            }
            if out.last() == Some(&b'\r') {
                out.pop();
            }
            if out.len() > max_len {
                return Err(io::Error::other(format!(
                    "single line length exceeds limit: {max_len}"
                )));
            }
            return Ok(Some(out));
        }
        any_read = true;
        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
            out.extend_from_slice(&buf[..pos]);
            reader.consume(pos + 1);
            if out.last() == Some(&b'\r') {
                out.pop();
            }
            if out.len() > max_len {
                return Err(io::Error::other(format!(
                    "single line length exceeds limit: {max_len}"
                )));
            }
            return Ok(Some(out));
        }
        let n = buf.len();
        if out.len().saturating_add(n) > max_len.saturating_add(1) {
            reader.consume(n);
            return Err(io::Error::other(format!(
                "single line length exceeds limit: {max_len}"
            )));
        }
        out.extend_from_slice(buf);
        reader.consume(n);
    }
}

/// Reads up to `count` raw lines, returning a partial batch on EOF (`pkg/util/util.go:258-271`).
// go: readLines L1
fn read_lines<R: BufRead>(reader: &mut R, count: usize) -> io::Result<Vec<Vec<u8>>> {
    let mut lines = Vec::with_capacity(count);
    for _ in 0..count {
        match read_line(reader)? {
            Some(line) => lines.push(line),
            None => break,
        }
    }
    Ok(lines)
}

/// Returns whether closed/half-open intervals `[a_begin, a_end]` and `[b_begin, b_end]` overlap
/// (`end == 0` or `end < begin` is treated as unbounded `i64::MAX`, matching Go `reader.go:853`).
// go: timeRangeOverlap L1
pub fn time_range_overlap(a_begin: i64, mut a_end: i64, b_begin: i64, mut b_end: i64) -> bool {
    if a_end == 0 || a_end < a_begin {
        a_end = i64::MAX;
    }
    if b_end == 0 || b_end < b_begin {
        b_end = i64::MAX;
    }
    a_begin <= b_end && a_end >= b_begin
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::Cursor;

    use super::*;
    use crate::stmtsummary::OPTS_LOCK;
    use crate::stmtsummary::v2::column::{
        AvgRequestUnitRead, DigestStr, ExecCountStr, SummaryBeginTimeStr,
    };
    use crate::stmtsummary::v2::record::test_helpers::{
        generate_stmt_exec_info_for_test, new_test_stmt_ctx,
    };

    struct RestoreStmtFilename(String);

    impl RestoreStmtFilename {
        fn set(path: String) -> Self {
            let mut prev = String::new();
            tidb_base::config::update_global(|cfg| {
                prev = std::mem::replace(&mut cfg.instance.stmt_summary_filename, path);
            });
            Self(prev)
        }
    }

    impl Drop for RestoreStmtFilename {
        fn drop(&mut self) {
            let prev = std::mem::take(&mut self.0);
            tidb_base::config::update_global(|cfg| {
                cfg.instance.stmt_summary_filename = prev;
            });
        }
    }

    async fn read_all_rows(reader: &mut HistoryReader) -> Vec<Vec<Datum>> {
        let mut results = Vec::new();
        while let Some(batch) = reader.rows_async().await.unwrap() {
            results.extend(batch);
        }
        results
    }

    #[test]
    fn test_time_range_overlap() {
        assert!(!time_range_overlap(1, 2, 3, 4));
        assert!(!time_range_overlap(3, 4, 1, 2));
        assert!(time_range_overlap(1, 2, 2, 3));
        assert!(time_range_overlap(1, 3, 2, 4));
        assert!(time_range_overlap(2, 4, 1, 3));
        assert!(time_range_overlap(1, 0, 3, 4));
        assert!(time_range_overlap(1, 0, 2, 0));
        assert!(time_range_overlap(5, 3, 10, 12)); // end < begin -> unbounded
    }

    #[test]
    fn test_read_line_limits_crlf_non_utf8_and_eof() {
        let mut cur = Cursor::new(b"line1\r\n\xff\xfe\nno_trailing_nl".as_slice());
        assert_eq!(read_line(&mut cur).unwrap(), Some(b"line1".to_vec()));
        assert_eq!(read_line(&mut cur).unwrap(), Some(vec![0xff, 0xfe]));
        assert_eq!(
            read_line(&mut cur).unwrap(),
            Some(b"no_trailing_nl".to_vec())
        );
        assert_eq!(read_line(&mut cur).unwrap(), None);

        // Limit enforcement matching Go `single line length exceeds limit: N`.
        let mut too_long = Cursor::new(b"123456\n".as_slice());
        let err = read_line_with_limit(&mut too_long, 5).unwrap_err();
        assert_eq!(err.to_string(), "single line length exceeds limit: 5");
    }

    #[test]
    fn test_stmt_file_valid_invalid_empty_and_seq_suffix() {
        let _guard = OPTS_LOCK.lock();
        let tmp = tempfile::tempdir().unwrap();
        let base_cfg = tmp.path().join("tidb-statements.log");
        let _restore = RestoreStmtFilename::set(base_cfg.to_string_lossy().into_owned());

        let rotated = tmp
            .path()
            .join("tidb-statements-2022-12-27T16-21-20.245.log");
        fs::write(
            &rotated,
            "{\"begin\":1,\"end\":2}\n{\"begin\":3,\"end\":4}\n",
        )
        .unwrap();
        let mut f = open_stmt_file(rotated.to_str().unwrap()).unwrap();
        assert_eq!(f.begin, 1);
        let expected_end =
            gotime::date(2022, 12, 27, 16, 21, 20, 245_000_000, &gotime::local()).unix();
        assert_eq!(f.end, expected_end);
        // Verify re-seeked back to offset 0.
        let mut br = BufReader::new(f.file.as_mut().unwrap());
        assert_eq!(
            read_line(&mut br).unwrap(),
            Some(b"{\"begin\":1,\"end\":2}".to_vec())
        );
        f.close();

        // Leading invalid lines (including non-UTF-8 bytes) are skipped.
        let invalid_lead = tmp
            .path()
            .join("tidb-statements-2022-12-27T16-21-20.245-3.log");
        let mut raw = b"invalid \xff line\n".to_vec();
        raw.extend_from_slice(b"{\"begin\":11,\"end\":22}\n");
        fs::write(&invalid_lead, &raw).unwrap();
        let mut f2 = open_stmt_file(invalid_lead.to_str().unwrap()).unwrap();
        assert_eq!(f2.begin, 11);
        // Same-millisecond `-3` collision suffix from RotatingFileSink parses cleanly.
        assert_eq!(f2.end, expected_end);
        f2.close();

        // Empty file yields begin = 0 without error.
        let empty = tmp.path().join("tidb-statements.log");
        fs::write(&empty, b"").unwrap();
        let mut f3 = open_stmt_file(empty.to_str().unwrap()).unwrap();
        assert_eq!(f3.begin, 0);
        assert_eq!(f3.end, 0);
        f3.close();
    }

    #[test]
    fn test_parse_end_ts_dir_prefix_non_timestamp_fallback_matches_go() {
        let _guard = OPTS_LOCK.lock();
        let tmp = tempfile::tempdir().unwrap();
        let base_cfg = tmp.path().join("tidb-statements.log");
        let _restore = RestoreStmtFilename::set(base_cfg.to_string_lossy().into_owned());

        // Under a directory-qualified StmtSummaryFilename, Go's `HasPrefix(Base(file), full_prefix + "-")`
        // never matches, so Go treats `tidb-statements-backup.log` as `end = 0` and reads it.
        let backup = tmp.path().join("tidb-statements-backup.log");
        fs::write(
            &backup,
            "{\"begin\":1700000000,\"end\":1700000010,\"digest\":\"edgecase1428\",\"exec_count\":1}\n",
        )
        .unwrap();
        let mut bf = open_stmt_file(backup.to_str().unwrap()).expect(
            "directory-qualified config must fall back to end=0 instead of dropping non-timestamped prefix-matching files",
        );
        assert_eq!(bf.begin, 1700000000);
        assert_eq!(bf.end, 0);
        bf.close();

        // HistoryReader must read the row from `tidb-statements-backup.log` (matching Go v8.5.8).
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let loc = gotime::fixed_zone("Asia/Shanghai", 8 * 3600);
        let rows = rt.block_on(async {
            let mut reader = new_history_reader(
                &[DigestStr, ExecCountStr],
                String::new(),
                loc,
                None,
                false,
                Some(HashSet::from(["edgecase1428".to_owned()])),
                Vec::new(),
                2,
            )
            .await
            .unwrap();
            let rows = read_all_rows(&mut reader).await;
            reader.close_async().await.unwrap();
            rows
        });
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0].get_string(), b"edgecase1428");
        assert_eq!(rows[0][1].get_int64(), 1);

        // Under a bare filename (no directory), Go's own `HasPrefix(stem, full_prefix + "-")`
        // DOES match, so an invalid timestamp suffix still returns an error.
        let _bare = RestoreStmtFilename::set("tidb-statements.log".to_owned());
        assert!(parse_end_ts("tidb-statements-backup.log").is_err());
    }

    #[test]
    fn test_stmt_files_discovery_pruning_and_go_bug_kept_prefix() {
        let _guard = OPTS_LOCK.lock();
        let tmp = tempfile::tempdir().unwrap();
        let base_cfg = tmp.path().join("tidb-statements.log");
        let _restore = RestoreStmtFilename::set(base_cfg.to_string_lossy().into_owned());

        let t1 = gotime::date(2022, 12, 27, 16, 21, 20, 245_000_000, &gotime::local());
        let f1 = tmp
            .path()
            .join("tidb-statements-2022-12-27T16-21-20.245.log");
        let f2 = tmp.path().join("tidb-statements.log");
        let unrelated = tmp.path().join("other.log");
        fs::write(
            &f1,
            format!(
                "{{\"begin\":{},\"end\":{}}}\n{{\"begin\":{},\"end\":{}}}\n",
                t1.unix() - 760,
                t1.unix() - 750,
                t1.unix() - 10,
                t1.unix()
            ),
        )
        .unwrap();
        fs::write(
            &f2,
            format!(
                "{{\"begin\":{},\"end\":{}}}\n{{\"begin\":{},\"end\":{}}}\n",
                t1.unix() - 10,
                t1.unix(),
                t1.unix() + 100,
                t1.unix() + 110
            ),
        )
        .unwrap();
        fs::write(&unrelated, "{\"begin\":1,\"end\":2}\n").unwrap();

        let cancel = AtomicBool::new(false);

        let mut all = new_stmt_files(&cancel, &[]).unwrap();
        assert_eq!(all.files.len(), 2);
        assert_eq!(all.files[0].path, f1.to_string_lossy());
        assert_eq!(all.files[1].path, f2.to_string_lossy());
        all.close();

        let mut both = new_stmt_files(
            &cancel,
            &[StmtTimeRange {
                begin: t1.unix() - 10,
                end: t1.unix() - 9,
            }],
        )
        .unwrap();
        assert_eq!(both.files.len(), 2);
        both.close();

        let mut only_f1 = new_stmt_files(
            &cancel,
            &[StmtTimeRange {
                begin: 0,
                end: t1.unix() - 11,
            }],
        )
        .unwrap();
        assert_eq!(only_f1.files.len(), 1);
        assert_eq!(only_f1.files[0].path, f1.to_string_lossy());
        only_f1.close();

        let mut none = new_stmt_files(&cancel, &[StmtTimeRange { begin: 0, end: 1 }]).unwrap();
        assert!(none.files.is_empty());
        none.close();

        let mut only_f2 = new_stmt_files(
            &cancel,
            &[StmtTimeRange {
                begin: t1.unix() + 1,
                end: 0,
            }],
        )
        .unwrap();
        assert_eq!(only_f2.files.len(), 1);
        assert_eq!(only_f2.files[0].path, f2.to_string_lossy());
        only_f2.close();

        // go-bug-kept: `./tidb-statements.log` matches 0 files because Go's filepath.Join(".", name)
        // strips `./` while prefix retains `./tidb-statements`.
        let _dot_restore = RestoreStmtFilename::set("./tidb-statements.log".to_owned());
        let mut dot_files = new_stmt_files(&cancel, &[]).unwrap();
        assert!(dot_files.files.is_empty());
        dot_files.close();
    }

    #[test]
    fn test_stmt_checker() {
        let mut checker = StmtChecker {
            user: None,
            has_process_priv: false,
            digests: None,
            time_ranges: Vec::new(),
        };
        assert!(checker.has_privilege(&BTreeMap::new()));

        checker.user = Some("user1".to_owned());
        assert!(!checker.has_privilege(&BTreeMap::new()));
        assert!(!checker.has_privilege(&BTreeMap::from([("user2".to_owned(), EmptyStruct {})])));
        assert!(checker.has_privilege(&BTreeMap::from([
            ("user1".to_owned(), EmptyStruct {}),
            ("user2".to_owned(), EmptyStruct {}),
        ])));

        checker.has_process_priv = true;
        assert!(checker.has_privilege(&BTreeMap::new()));

        assert!(checker.is_digest_valid("digest1"));
        checker.digests = Some(HashSet::from(["digest2".to_owned()]));
        assert!(!checker.is_digest_valid("digest1"));
        assert!(checker.is_digest_valid("digest2"));

        assert!(checker.is_time_valid(1, 2));
        assert!(!checker.need_stop(2));
        assert!(!checker.need_stop(3));

        checker.time_ranges = vec![StmtTimeRange { begin: 1, end: 2 }];
        assert!(checker.is_time_valid(1, 2));
        assert!(!checker.is_time_valid(3, 4));
        assert!(!checker.need_stop(2));
        assert!(checker.need_stop(3));
    }

    #[test]
    fn test_mem_reader_rows_evicted_and_n10_boundary() {
        let loc = gotime::fixed_zone("Asia/Shanghai", 8 * 3600);
        // N10 RU column fails before Open at constructor time.
        assert!(
            new_mem_reader(
                None,
                &[AvgRequestUnitRead],
                String::new(),
                Arc::clone(&loc),
                None,
                false,
                None,
                Vec::new(),
            )
            .is_err()
        );

        let (ss, _storage) = StmtSummary::new_for_test(3);
        let sc = new_test_stmt_ctx();
        for d in ["digest1", "digest2", "digest3", "digest4", "digest5"] {
            let info = generate_stmt_exec_info_for_test(d, &sc);
            ss.add(&info);
            ss.add(&info);
        }

        let reader = new_mem_reader(
            Some(Arc::clone(&ss)),
            &[DigestStr, ExecCountStr, SummaryBeginTimeStr],
            String::new(),
            Arc::clone(&loc),
            None,
            false,
            None,
            Vec::new(),
        )
        .unwrap();
        let rows = reader.rows();
        assert_eq!(rows.len(), 4); // 3 active + 1 evicted summary row
        assert_eq!(rows[0].len(), 3);
        assert_eq!(ss.evicted().unwrap().len(), 3);

        // Digest filter excludes evicted row and returns only matching active record.
        let filtered = new_mem_reader(
            Some(Arc::clone(&ss)),
            &[DigestStr, ExecCountStr],
            String::new(),
            loc,
            None,
            false,
            Some(HashSet::from(["digest5".to_owned()])),
            Vec::new(),
        )
        .unwrap();
        let frows = filtered.rows();
        assert_eq!(frows.len(), 1);
        assert_eq!(frows[0][0].get_string(), b"digest5");

        ss.close();
    }

    #[test]
    fn test_history_reader_ranges_digests_invalid_lines_and_cancel() {
        let _guard = OPTS_LOCK.lock();
        let tmp = tempfile::tempdir().unwrap();
        let base_cfg = tmp.path().join("tidb-statements.log");
        let _restore = RestoreStmtFilename::set(base_cfg.to_string_lossy().into_owned());

        let f1 = tmp
            .path()
            .join("tidb-statements-2022-12-27T16-21-20.245.log");
        let f2 = tmp.path().join("tidb-statements.log");
        // Use timestamps around local 2022-12-27T16-21-20.245 so timezone tests under TZ=Asia/Tokyo
        // and UTC both exercise file pruning cleanly.
        let t_rot = gotime::date(2022, 12, 27, 16, 21, 20, 245_000_000, &gotime::local()).unix();
        let b1 = t_rot - 760;
        let b2 = t_rot - 10;
        let b3 = t_rot + 100;
        fs::write(
            &f1,
            format!(
                "{{\"begin\":{b1},\"end\":{},\"digest\":\"digest1\",\"exec_count\":10}}\n\
                 {{\"begin\":{b2},\"end\":{},\"digest\":\"digest2\",\"exec_count\":20}}\n",
                b1 + 10,
                b2 + 10
            ),
        )
        .unwrap();
        fs::write(
            &f2,
            format!(
                "{{\"begin\":{b2},\"end\":{},\"digest\":\"digest2\",\"exec_count\":30}}\n\
                 {{\"begin\":{b3},\"end\":{},\"digest\":\"digest3\",\"exec_count\":40}}\n",
                b2 + 10,
                b3 + 10
            ),
        )
        .unwrap();

        let loc = gotime::fixed_zone("Asia/Shanghai", 8 * 3600);
        let cols = [DigestStr, ExecCountStr];
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let cases: Vec<(Option<HashSet<String>>, Vec<StmtTimeRange>, usize)> = vec![
                (None, vec![], 4),
                (Some(HashSet::from(["digest2".to_owned()])), vec![], 2),
                (
                    None,
                    vec![StmtTimeRange {
                        begin: 0,
                        end: b1 - 1,
                    }],
                    0,
                ),
                (
                    None,
                    vec![StmtTimeRange {
                        begin: 0,
                        end: b2 - 1,
                    }],
                    1,
                ),
                (None, vec![StmtTimeRange { begin: 0, end: b2 }], 3),
                (None, vec![StmtTimeRange { begin: 0, end: b3 }], 4),
                (None, vec![StmtTimeRange { begin: b2, end: b3 }], 3),
                (
                    None,
                    vec![StmtTimeRange {
                        begin: b3 + 10,
                        end: 0,
                    }],
                    1,
                ),
                (
                    None,
                    vec![StmtTimeRange {
                        begin: b3 + 11,
                        end: 0,
                    }],
                    0,
                ),
                (None, vec![StmtTimeRange { begin: 0, end: 0 }], 4),
            ];

            for (digests, ranges, expected) in cases {
                let mut reader = new_history_reader(
                    &cols,
                    String::new(),
                    Arc::clone(&loc),
                    None,
                    false,
                    digests,
                    ranges,
                    4,
                )
                .await
                .unwrap();
                let rows = read_all_rows(&mut reader).await;
                reader.close_async().await.unwrap();
                assert_eq!(rows.len(), expected);
                for row in &rows {
                    assert_eq!(row.len(), cols.len());
                }
            }

            // Invalid lines (including raw non-UTF-8 bytes) and truncated footer are skipped.
            fs::remove_file(&f1).unwrap();
            let mut mixed = b"invalid \xff\xfe header line\n".to_vec();
            mixed.extend_from_slice(
                format!(
                    "{{\"begin\":{b2},\"end\":{},\"digest\":\"digest2\",\"exec_count\":30}}\n",
                    b2 + 10
                )
                .as_bytes(),
            );
            mixed.extend_from_slice(b"corrupted \x80 line\n");
            mixed.extend_from_slice(
                format!(
                    "{{\"begin\":{b3},\"end\":{},\"digest\":\"digest3\",\"exec_count\":40}}\n",
                    b3 + 10
                )
                .as_bytes(),
            );
            mixed.extend_from_slice(b"invalid footer line");
            fs::write(&f2, &mixed).unwrap();

            let mut inv_reader = new_history_reader(
                &cols,
                String::new(),
                Arc::clone(&loc),
                None,
                false,
                None,
                vec![],
                2,
            )
            .await
            .unwrap();
            let rows = read_all_rows(&mut inv_reader).await;
            inv_reader.close_async().await.unwrap();
            assert_eq!(rows.len(), 2);

            // Early close_async and non-blocking Drop both exit cleanly with many lines.
            let mut big = String::new();
            for i in 0..500 {
                big.push_str(&format!(
                    "{{\"begin\":{},\"end\":{},\"digest\":\"d{i}\",\"exec_count\":1}}\n",
                    b2 + i,
                    b2 + i + 1
                ));
            }
            fs::write(&f2, big).unwrap();

            let mut early_close = new_history_reader(
                &cols,
                String::new(),
                Arc::clone(&loc),
                None,
                false,
                None,
                vec![],
                4,
            )
            .await
            .unwrap();
            let _ = early_close.rows_async().await.unwrap();
            early_close.close_async().await.unwrap();

            let dropped =
                new_history_reader(&cols, String::new(), loc, None, false, None, vec![], 4)
                    .await
                    .unwrap();
            drop(dropped);
        });
    }
}
