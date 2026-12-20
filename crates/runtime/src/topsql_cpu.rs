//! N9 D3 (`#116`) per-statement TiDB CPU accounting for Top SQL and `Tidb_cpu_time`.
//!
//! Replaces Go TiDB's `runtime/pprof` 1s CPU profile + goroutine-label parsing
//! (`pkg/util/topsql/collector/cpu.go`) with poll wall-time recording and 10ms
//! `CLOCK_THREAD_CPUTIME_ID` window apportionment on Tokio worker threads:
//!
//! - **OFF fast path**: a single `Ordering::Relaxed` load (`is_enabled()`). Zero syscalls,
//!   zero TLS window updates, zero allocations.
//! - **ON hot path**: each `Instrumented::poll` records only the poll's wall `Duration`
//!   (already measured by `slice.rs`) into a thread-local `ThreadCpuWindow` — zero locks,
//!   zero cross-core atomic writes, zero syscalls.
//! - **Thread CPU reads (`CLOCK_THREAD_CPUTIME_ID`)**: performed only at three boundaries:
//!   1. Every 10ms window expiry on an active worker thread;
//!   2. When a worker thread is about to park (`on_thread_park`) with non-empty entries;
//!   3. On thread exit (`Drop for ThreadCpuWindow`, writing only to a `static LazyLock`
//!      sharded bucket and never touching any other `thread_local!`).
//! - **Zero-syscall statement tail credit**: `credit_current_stmt_tail_and_seal()` credits
//!   the current statement's unclosed tail in this worker's window using `last_cpu_ratio`
//!   (no syscall) and seals the tag so subsequent flushes on any thread never double-credit
//!   `StmtCpuSink`, while the 1s Top SQL bucket still receives the exact 10ms apportioned CPU.

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use parking_lot::Mutex;
use parking_lot::RwLock;

/// Apportionment window length (N9 §6.1b benchmarked upper bound <= 0.66% at 100%).
pub const WINDOW_DURATION: Duration = Duration::from_millis(10);

const BUCKET_SHARDS: usize = 32;
const ONE_F64_BITS: u64 = 1.0_f64.to_bits();

/// Process-wide switch checked on every `Instrumented::poll` via a single `Relaxed` load.
/// Driven by `SqlCpuCollector::do_register` / `do_unregister` (replaces Go `cpuprofile.Register`).
static TOPSQL_CPU_ENABLED: AtomicBool = AtomicBool::new(false);

/// Incremented every time Top SQL CPU accounting transitions to enabled so worker threads
/// discard stale pre-disable `CLOCK_THREAD_CPUTIME_ID` baselines before attributing new work.
static ENABLE_EPOCH: AtomicU64 = AtomicU64::new(0);

/// Serializes `set_enabled` transitions so concurrent enable/disable calls cannot interleave.
/// `is_enabled()` remains a lock-free single `Relaxed` load.
static ENABLE_LOCK: Mutex<()> = Mutex::new(());

static NEXT_TAG_ID: AtomicU64 = AtomicU64::new(1);
static NEXT_SHARD_IDX: AtomicUsize = AtomicUsize::new(0);

#[cfg(test)]
static THREAD_CPU_CLOCK_READS: AtomicU64 = AtomicU64::new(0);

/// Inline 32-byte digest (zero heap allocation; `len == 0` represents empty).
#[derive(Clone, Copy)]
pub struct SmallDigest {
    bytes: [u8; 32],
    len: u8,
}

impl SmallDigest {
    /// Empty digest (`len == 0`).
    pub const EMPTY: Self = Self {
        bytes: [0u8; 32],
        len: 0,
    };

    /// Build a `SmallDigest` from raw bytes (truncated to 32 bytes; zero-padded tail).
    // glue: inline digest constructor
    pub fn from_slice(src: &[u8]) -> Self {
        let n = src.len().min(32);
        let mut bytes = [0u8; 32];
        bytes[..n].copy_from_slice(&src[..n]);
        Self {
            bytes,
            len: n as u8,
        }
    }

    /// Raw digest bytes.
    // glue: inline digest accessor
    pub fn as_bytes(&self) -> &[u8] {
        let n = usize::from(self.len).min(32);
        &self.bytes[..n]
    }

    /// Reports whether the digest is empty.
    // glue: inline digest predicate
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl Default for SmallDigest {
    // glue: Default
    fn default() -> Self {
        Self::EMPTY
    }
}

impl PartialEq for SmallDigest {
    // glue: PartialEq on active bytes
    fn eq(&self, other: &Self) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl Eq for SmallDigest {}

impl Hash for SmallDigest {
    // glue: Hash on active bytes
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_bytes().hash(state);
    }
}

impl fmt::Debug for SmallDigest {
    // glue: Debug
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SmallDigest(")?;
        for b in self.as_bytes() {
            write!(f, "{b:02x}")?;
        }
        f.write_str(")")
    }
}

/// Weak callback for statement-level `Tidb_cpu_time`.
///
/// Implementations MUST hold only a `Weak<SQLCPUUsages>` (never a strong `Arc`) so a
/// task tag cannot retain session CPU structures past session close.
pub trait StmtCpuSink: Send + Sync {
    // glue: statement-level CPU sink callback (implemented via Weak<SQLCPUUsages> in higher crate)
    fn merge_tidb_cpu_time(&self, sql_id: u64, d: Duration);
}

/// Shared state for one statement execution's CPU attribution, inherited by child tasks
/// spawned via `ExecPool::spawn` and `BlockingPool::{spawn_blocking, try_spawn_blocking}`.
pub(crate) struct TopSqlTagInner {
    digests: RwLock<(SmallDigest, SmallDigest)>,
    sampled_for_topsql: AtomicBool,
    sample_weight_bits: AtomicU64,
    account_stmt_cpu: AtomicBool,
    sealed: AtomicBool,
    conn_id: u64,
    sql_id: u64,
    stmt_cpu_sink: Option<Arc<dyn StmtCpuSink>>,
    tag_id: u64,
}

impl TopSqlTagInner {
    // glue: tag allocation
    fn new(
        conn_id: u64,
        sql_id: u64,
        stmt_cpu_sink: Option<Arc<dyn StmtCpuSink>>,
        sampled_for_topsql: bool,
        sample_weight: f64,
        account_stmt_cpu: bool,
        digests: (SmallDigest, SmallDigest),
    ) -> Self {
        let weight_bits = if sample_weight.is_finite() && sample_weight > 0.0 {
            sample_weight.to_bits()
        } else {
            0.0_f64.to_bits()
        };
        Self {
            digests: RwLock::new(digests),
            sampled_for_topsql: AtomicBool::new(sampled_for_topsql),
            sample_weight_bits: AtomicU64::new(weight_bits),
            account_stmt_cpu: AtomicBool::new(account_stmt_cpu),
            sealed: AtomicBool::new(false),
            conn_id,
            sql_id,
            stmt_cpu_sink,
            tag_id: NEXT_TAG_ID.fetch_add(1, Ordering::Relaxed),
        }
    }

    /// Create an unsealed sibling tag with a fresh `tag_id` preserving process/sampling state
    /// (used when a multi-statement query advances to a new SQL digest on the same connection).
    // glue: sibling tag for multi-statement isolation
    fn fork_with_digests(&self, digests: (SmallDigest, SmallDigest)) -> Self {
        Self {
            digests: RwLock::new(digests),
            sampled_for_topsql: AtomicBool::new(self.sampled_for_topsql.load(Ordering::Relaxed)),
            sample_weight_bits: AtomicU64::new(self.sample_weight_bits.load(Ordering::Relaxed)),
            account_stmt_cpu: AtomicBool::new(self.account_stmt_cpu.load(Ordering::Relaxed)),
            sealed: AtomicBool::new(false),
            conn_id: self.conn_id,
            sql_id: self.sql_id,
            stmt_cpu_sink: self.stmt_cpu_sink.clone(),
            tag_id: NEXT_TAG_ID.fetch_add(1, Ordering::Relaxed),
        }
    }
}

/// Handle to a task's Top SQL attribution state. Cheap to clone (`Arc`).
#[derive(Clone)]
pub struct TopSqlTaskTag {
    pub(crate) inner: Arc<TopSqlTagInner>,
}

impl TopSqlTaskTag {
    /// Construct a new task tag for one statement execution.
    // glue: constructor
    pub fn new(
        conn_id: u64,
        sql_id: u64,
        stmt_cpu_sink: Option<Arc<dyn StmtCpuSink>>,
        sampled_for_topsql: bool,
        sample_weight: f64,
        account_stmt_cpu: bool,
    ) -> Self {
        Self {
            inner: Arc::new(TopSqlTagInner::new(
                conn_id,
                sql_id,
                stmt_cpu_sink,
                sampled_for_topsql,
                sample_weight,
                account_stmt_cpu,
                (SmallDigest::EMPTY, SmallDigest::EMPTY),
            )),
        }
    }

    /// Update `(sql_digest, plan_digest)` in place.
    // glue: digest setter
    pub fn set_digests(&self, sql_digest: SmallDigest, plan_digest: SmallDigest) {
        let mut d = self.inner.digests.write();
        *d = (sql_digest, plan_digest);
    }

    /// Snapshot current `(sql_digest, plan_digest)`.
    // glue: digest getter
    pub fn digests(&self) -> (SmallDigest, SmallDigest) {
        *self.inner.digests.read()
    }

    /// Connection ID bound to this tag.
    // glue: accessor
    pub fn conn_id(&self) -> u64 {
        self.inner.conn_id
    }

    /// Monotonic statement ID bound to this tag.
    // glue: accessor
    pub fn sql_id(&self) -> u64 {
        self.inner.sql_id
    }

    /// Whether `credit_current_stmt_tail_and_seal` has sealed this tag.
    // glue: accessor
    pub fn is_sealed(&self) -> bool {
        self.inner.sealed.load(Ordering::Acquire)
    }

    /// Whether this execution is sampled into Top SQL 1s CPU buckets.
    // glue: accessor
    pub fn sampled_for_topsql(&self) -> bool {
        self.inner.sampled_for_topsql.load(Ordering::Relaxed)
    }

    /// Extrapolation weight snapshotted at statement entry (`1.0` at 100%).
    // glue: accessor
    pub fn sample_weight(&self) -> f64 {
        f64::from_bits(self.inner.sample_weight_bits.load(Ordering::Relaxed))
    }

    /// Whether this execution accounts into statement-level `Tidb_cpu_time`.
    // glue: accessor
    pub fn account_stmt_cpu(&self) -> bool {
        self.inner.account_stmt_cpu.load(Ordering::Relaxed)
    }
}

/// RAII guard restoring the previous `TopSqlTaskTag` on the current instrumented task.
///
/// Safe no-op outside an instrumented `ExecPool` task or when inactive (e.g. an in-place
/// digest update on the same unsealed statement tag).
#[must_use = "hold the TopSqlTagGuard for the scope of the attached tag/digest; dropping it immediately restores the previous tag"]
pub struct TopSqlTagGuard {
    prev: Option<Arc<TopSqlTagInner>>,
    active: bool,
}

impl TopSqlTagGuard {
    // glue: inactive no-op guard
    fn inactive() -> Self {
        Self {
            prev: None,
            active: false,
        }
    }

    /// Reports whether dropping this guard will restore a previous tag.
    // glue: guard state predicate (tests)
    pub fn is_active(&self) -> bool {
        self.active
    }
}

impl Drop for TopSqlTagGuard {
    // glue: RAII tag restore
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        let prev = self.prev.take();
        replace_task_tag_raw(prev);
    }
}

// -----------------------------------------------------------------------------
// Global toggle & sharded 1s CPU buckets

#[repr(align(128))]
struct CpuBucketShard {
    map: Mutex<HashMap<(SmallDigest, SmallDigest), u64>>,
}

impl CpuBucketShard {
    // glue: shard constructor
    fn new() -> Self {
        Self {
            map: Mutex::new(HashMap::new()),
        }
    }
}

static CPU_BUCKETS: LazyLock<[CpuBucketShard; BUCKET_SHARDS]> =
    LazyLock::new(|| std::array::from_fn(|_| CpuBucketShard::new()));

/// Fast-path check: `true` when Top SQL CPU window accounting is active.
///
/// Single `Ordering::Relaxed` load; zero indirection.
// glue: N9 D3 hot-path enable check
#[inline]
pub fn is_enabled() -> bool {
    TOPSQL_CPU_ENABLED.load(Ordering::Relaxed)
}

/// Enable or disable Top SQL CPU window accounting.
///
/// Serialized by `ENABLE_LOCK` so concurrent enable/disable calls cannot interleave.
/// On `false -> true` transitions, bumps `ENABLE_EPOCH` so worker threads discard stale
/// pre-disable `CLOCK_THREAD_CPUTIME_ID` baselines before attributing new work.
// glue: N9 D3 active toggle (called by SqlCpuCollector::do_register / do_unregister)
pub fn set_enabled(enabled: bool) {
    let _guard = ENABLE_LOCK.lock();
    if enabled {
        if !TOPSQL_CPU_ENABLED.load(Ordering::Relaxed) {
            ENABLE_EPOCH.fetch_add(1, Ordering::AcqRel);
            TOPSQL_CPU_ENABLED.store(true, Ordering::Release);
        }
    } else {
        TOPSQL_CPU_ENABLED.store(false, Ordering::Release);
    }
}

// glue: current epoch read
#[inline]
fn current_epoch() -> u64 {
    ENABLE_EPOCH.load(Ordering::Acquire)
}

/// Drain all accumulated `(sql_digest, plan_digest) -> weighted_cpu_ns` across shards.
///
/// Called once per second by `SqlCpuCollector`.
// glue: 1s bucket drain for SqlCpuCollector
pub fn drain_cpu_buckets() -> HashMap<(SmallDigest, SmallDigest), u64> {
    let mut out: HashMap<(SmallDigest, SmallDigest), u64> = HashMap::new();
    for shard in CPU_BUCKETS.iter() {
        let local = {
            let mut guard = shard.map.lock();
            if guard.is_empty() {
                continue;
            }
            std::mem::take(&mut *guard)
        };
        for (k, v) in local {
            let entry = out.entry(k).or_insert(0);
            *entry = entry.saturating_add(v);
        }
    }
    out
}

// glue: thread CPU clock wrapper reusing stall::thread_cpu_time
#[inline]
fn thread_cpu_now() -> Option<Duration> {
    #[cfg(test)]
    THREAD_CPU_CLOCK_READS.fetch_add(1, Ordering::Relaxed);
    crate::stall::thread_cpu_time()
}

// glue: integer fast-path weight scaling (spec §4.2)
#[inline]
fn scale_cpu_ns(cpu_ns: u64, weight_bits: u64) -> u64 {
    if weight_bits == ONE_F64_BITS {
        return cpu_ns;
    }
    let w = f64::from_bits(weight_bits);
    if !w.is_finite() || w <= 0.0 {
        return 0;
    }
    let scaled = (cpu_ns as f64 * w).round();
    if !scaled.is_finite() || scaled >= (u64::MAX as f64) {
        u64::MAX
    } else if scaled <= 0.0 {
        0
    } else {
        scaled as u64
    }
}

// glue: credit one tag's CPU directly (used by BlockingCpuGuard)
fn credit_single_tag(tag: &TopSqlTagInner, cpu: Duration) {
    let cpu_ns = u64::try_from(cpu.as_nanos()).unwrap_or(u64::MAX);
    if cpu_ns == 0 {
        return;
    }
    if !tag.sealed.load(Ordering::Acquire)
        && tag.account_stmt_cpu.load(Ordering::Relaxed)
        && let Some(sink) = tag.stmt_cpu_sink.as_ref()
    {
        sink.merge_tidb_cpu_time(tag.sql_id, cpu);
    }
    if tag.sampled_for_topsql.load(Ordering::Relaxed) {
        let (sql_digest, plan_digest) = *tag.digests.read();
        if !sql_digest.is_empty() {
            let weighted = scale_cpu_ns(cpu_ns, tag.sample_weight_bits.load(Ordering::Relaxed));
            if weighted > 0 {
                let shard = (tag.tag_id as usize) % BUCKET_SHARDS;
                let mut map = CPU_BUCKETS[shard].map.lock();
                let slot = map.entry((sql_digest, plan_digest)).or_insert(0);
                *slot = slot.saturating_add(weighted);
            }
        }
    }
}

/// RAII CPU guard for `BlockingPool` closures (`spawn_blocking` / `try_spawn_blocking`).
///
/// Blocking tasks are low-frequency and run off the Tokio worker pool, so reading
/// `CLOCK_THREAD_CPUTIME_ID` at closure start and drop gives exact CPU attribution
/// even if the closure unwinds.
pub(crate) struct BlockingCpuGuard {
    tag: Arc<TopSqlTagInner>,
    start_cpu: Option<Duration>,
}

impl BlockingCpuGuard {
    // glue: N9 §8 #1 BlockingPool CPU propagation
    pub(crate) fn new(tag: TopSqlTaskTag) -> Self {
        Self {
            tag: tag.inner,
            start_cpu: thread_cpu_now(),
        }
    }
}

impl Drop for BlockingCpuGuard {
    // glue: N9 §8 #1 BlockingPool CPU flush on return or unwind
    fn drop(&mut self) {
        let Some(start) = self.start_cpu else {
            return;
        };
        let Some(end) = thread_cpu_now() else {
            return;
        };
        let cpu = end.saturating_sub(start);
        credit_single_tag(&self.tag, cpu);
    }
}

// -----------------------------------------------------------------------------
// Thread-local 10ms apportionment window

struct WindowEntry {
    tag: Arc<TopSqlTagInner>,
    wall_ns: u64,
    stmt_credited: bool,
}

struct ThreadCpuWindow {
    shard_idx: usize,
    epoch: u64,
    window_start: Option<Instant>,
    thread_cpu_start: Option<Duration>,
    last_cpu_ratio: f64,
    entries: Vec<WindowEntry>,
    other_wall_ns: u64,
}

impl ThreadCpuWindow {
    // glue: per-thread window constructor
    fn new(epoch: u64) -> Self {
        Self {
            shard_idx: NEXT_SHARD_IDX.fetch_add(1, Ordering::Relaxed) % BUCKET_SHARDS,
            epoch,
            window_start: None,
            thread_cpu_start: None,
            last_cpu_ratio: 1.0,
            entries: Vec::new(),
            other_wall_ns: 0,
        }
    }

    // glue: reset window state on epoch change
    fn reset_for_epoch(&mut self, epoch: u64) {
        self.epoch = epoch;
        self.window_start = None;
        self.thread_cpu_start = None;
        self.last_cpu_ratio = 1.0;
        self.entries.clear();
        self.other_wall_ns = 0;
    }

    // glue: accumulate wall ns into window entries without touching clocks
    fn add_slice(&mut self, tag: Option<&Arc<TopSqlTagInner>>, slice_ns: u64) {
        if slice_ns == 0 {
            return;
        }
        if let Some(tag) = tag {
            if let Some(entry) = self.entries.iter_mut().find(|e| e.tag.tag_id == tag.tag_id) {
                entry.wall_ns = entry.wall_ns.saturating_add(slice_ns);
            } else {
                self.entries.push(WindowEntry {
                    tag: Arc::clone(tag),
                    wall_ns: slice_ns,
                    stmt_credited: false,
                });
            }
        } else {
            self.other_wall_ns = self.other_wall_ns.saturating_add(slice_ns);
        }
    }

    // glue: take pending flush for non-empty entries, updating ratio & baseline
    fn take_flush(
        &mut self,
        cpu_start: Duration,
        next_window_start: Option<Instant>,
    ) -> Option<PendingFlush> {
        let Some(cpu_now) = thread_cpu_now() else {
            self.entries.clear();
            self.other_wall_ns = 0;
            self.window_start = next_window_start;
            return None;
        };
        let delta_cpu_ns =
            u64::try_from(cpu_now.saturating_sub(cpu_start).as_nanos()).unwrap_or(u64::MAX);
        let tagged_wall: u64 = self
            .entries
            .iter()
            .fold(0u64, |acc, e| acc.saturating_add(e.wall_ns));
        let total_wall = tagged_wall.saturating_add(self.other_wall_ns);
        if total_wall > 0 {
            self.last_cpu_ratio = (delta_cpu_ns as f64 / total_wall as f64).clamp(0.0, 1.0);
        }
        let entries = std::mem::take(&mut self.entries);
        let other_wall = self.other_wall_ns;
        self.other_wall_ns = 0;
        self.window_start = next_window_start;
        self.thread_cpu_start = Some(cpu_now);
        Some(PendingFlush {
            shard_idx: self.shard_idx,
            entries,
            other_wall,
            delta_cpu_ns,
        })
    }
}

/// Apportion `delta_cpu_ns` across `entries` (plus `other_wall_ns`) into `StmtCpuSink`s
/// (when `credit_stmt_sink` is `true`) and the static `CPU_BUCKETS[shard_idx]`.
///
/// MUST be called with no `CPU_WINDOW` `RefCell` borrow held and without accessing any
/// `thread_local!`. On thread exit (`Drop for ThreadCpuWindow`), `credit_stmt_sink` is
/// `false` so arbitrary higher-crate sinks are never invoked inside a TLS destructor.
// glue: window apportionment
fn apportion_and_commit(
    shard_idx: usize,
    entries: &mut Vec<WindowEntry>,
    other_wall_ns: u64,
    delta_cpu_ns: u64,
    credit_stmt_sink: bool,
) {
    let tagged_wall: u64 = entries
        .iter()
        .fold(0u64, |acc, e| acc.saturating_add(e.wall_ns));
    let total_wall = tagged_wall.saturating_add(other_wall_ns);
    if total_wall == 0 || delta_cpu_ns == 0 {
        entries.clear();
        return;
    }

    // Batch Top SQL bucket updates so we lock `CPU_BUCKETS[shard_idx]` at most once per window.
    let mut bucket_updates: Vec<((SmallDigest, SmallDigest), u64)> = Vec::new();
    for entry in entries.drain(..) {
        if entry.wall_ns == 0 {
            continue;
        }
        let share_ns =
            (u128::from(delta_cpu_ns) * u128::from(entry.wall_ns) / u128::from(total_wall)) as u64;
        if share_ns == 0 {
            continue;
        }
        let tag = &entry.tag;
        if credit_stmt_sink
            && !entry.stmt_credited
            && !tag.sealed.load(Ordering::Acquire)
            && tag.account_stmt_cpu.load(Ordering::Relaxed)
            && let Some(sink) = tag.stmt_cpu_sink.as_ref()
        {
            sink.merge_tidb_cpu_time(tag.sql_id, Duration::from_nanos(share_ns));
        }
        if tag.sampled_for_topsql.load(Ordering::Relaxed) {
            let (sql_digest, plan_digest) = *tag.digests.read();
            if !sql_digest.is_empty() {
                let weighted =
                    scale_cpu_ns(share_ns, tag.sample_weight_bits.load(Ordering::Relaxed));
                if weighted > 0 {
                    bucket_updates.push(((sql_digest, plan_digest), weighted));
                }
            }
        }
    }

    if !bucket_updates.is_empty() {
        let mut map = CPU_BUCKETS[shard_idx].map.lock();
        for (key, weighted) in bucket_updates {
            let slot = map.entry(key).or_insert(0);
            *slot = slot.saturating_add(weighted);
        }
    }
}

impl Drop for ThreadCpuWindow {
    // glue: thread-exit flush using only static LazyLock CPU_BUCKETS (no TLS access, no external sink)
    fn drop(&mut self) {
        if self.entries.is_empty() || !is_enabled() || self.epoch != current_epoch() {
            self.entries.clear();
            return;
        }
        let Some(cpu_start) = self.thread_cpu_start else {
            self.entries.clear();
            return;
        };
        let Some(cpu_now) = thread_cpu_now() else {
            self.entries.clear();
            return;
        };
        let delta_cpu_ns =
            u64::try_from(cpu_now.saturating_sub(cpu_start).as_nanos()).unwrap_or(u64::MAX);
        apportion_and_commit(
            self.shard_idx,
            &mut self.entries,
            self.other_wall_ns,
            delta_cpu_ns,
            false,
        );
    }
}

thread_local! {
    static CPU_WINDOW: RefCell<Option<ThreadCpuWindow>> = const { RefCell::new(None) };
}

/// Ensure this worker thread has a fresh `CLOCK_THREAD_CPUTIME_ID` baseline before the
/// first poll after Top SQL is enabled. Fast path (baseline already present for current
/// epoch): zero syscalls.
// glue: pre-poll baseline initialization
pub(crate) fn ensure_thread_baseline(now: Instant) {
    let epoch = current_epoch();
    let _ = CPU_WINDOW.try_with(|cell| {
        let mut slot = cell.borrow_mut();
        let w = slot.get_or_insert_with(|| ThreadCpuWindow::new(epoch));
        if w.epoch != epoch {
            w.reset_for_epoch(epoch);
        }
        if w.thread_cpu_start.is_none() {
            w.thread_cpu_start = thread_cpu_now();
            w.window_start = Some(now);
        } else if w.window_start.is_none() {
            w.window_start = Some(now);
        }
    });
}

/// Deferred 10ms window flush returned so callers can drop any `TASK` `RefCell` borrow
/// before invoking external `StmtCpuSink` callbacks or locking the static bucket shard.
pub(crate) struct PendingFlush {
    shard_idx: usize,
    entries: Vec<WindowEntry>,
    other_wall: u64,
    delta_cpu_ns: u64,
}

impl PendingFlush {
    // glue: commit flushed window outside RefCell borrows
    pub(crate) fn commit(mut self) {
        apportion_and_commit(
            self.shard_idx,
            &mut self.entries,
            self.other_wall,
            self.delta_cpu_ns,
            true,
        );
        // Recycle the cleared Vec buffer back into TLS to avoid steady-state reallocations.
        let _ = CPU_WINDOW.try_with(|cell| {
            if let Some(w) = cell.borrow_mut().as_mut()
                && w.entries.is_empty()
            {
                w.entries = self.entries;
            }
        });
    }
}

/// Record one wall-time slice into the calling thread's 10ms window, returning a
/// [`PendingFlush`] if the window expired. Callers MUST drop any `TASK` borrows before
/// calling [`PendingFlush::commit`].
// glue: poll / slice accounting (zero Arc::clone on steady-state polls)
pub(crate) fn record_poll_slice_pending(
    tag: Option<&Arc<TopSqlTagInner>>,
    slice_d: Duration,
    now: Instant,
) -> Option<PendingFlush> {
    let epoch = current_epoch();
    let slice_ns = u64::try_from(slice_d.as_nanos()).unwrap_or(u64::MAX);

    CPU_WINDOW
        .try_with(|cell| {
            let mut slot = cell.borrow_mut();
            let w = slot.get_or_insert_with(|| ThreadCpuWindow::new(epoch));
            if w.epoch != epoch {
                // Top SQL turned on mid-poll: start a clean baseline without attributing
                // pre-enable thread CPU.
                w.reset_for_epoch(epoch);
                w.thread_cpu_start = thread_cpu_now();
                w.window_start = Some(now);
                return None;
            }
            let Some(cpu_start) = w.thread_cpu_start else {
                w.thread_cpu_start = thread_cpu_now();
                w.window_start = Some(now);
                return None;
            };
            let window_start = *w.window_start.get_or_insert(now);
            w.add_slice(tag, slice_ns);

            if now.saturating_duration_since(window_start) < WINDOW_DURATION {
                return None;
            }

            if w.entries.is_empty() {
                // Only untagged work ran in the last 10ms: drop untagged wall time and
                // refresh baseline lazily on the next poll (zero syscalls here).
                w.other_wall_ns = 0;
                w.window_start = None;
                w.thread_cpu_start = None;
                return None;
            }

            w.take_flush(cpu_start, Some(now))
        })
        .ok()
        .flatten()
}

/// Record one wall-time slice and immediately commit if the 10ms window expired.
// glue: slice accounting for tag swap paths (no TASK borrow held)
fn record_poll_slice(tag: Option<&Arc<TopSqlTagInner>>, slice_d: Duration, now: Instant) {
    if let Some(pending) = record_poll_slice_pending(tag, slice_d, now) {
        pending.commit();
    }
}

/// Flush the calling worker thread's open window if it holds any tagged entries.
///
/// Hooked into Tokio's `Builder::on_thread_park` so idle workers never hold onto
/// `Arc<TopSqlTagInner>` or delay reporting. Zero syscalls when `entries` is empty
/// or when Top SQL is disabled.
// glue: on_thread_park flush
pub fn flush_current_thread_if_nonempty() {
    let enabled = is_enabled();
    let epoch = current_epoch();

    let pending: Option<PendingFlush> = CPU_WINDOW
        .try_with(|cell| {
            // Fast path when Top SQL has never run on this thread.
            if cell.borrow().is_none() {
                return None;
            }
            let mut slot = cell.borrow_mut();
            let w = slot.as_mut()?;

            if !enabled || w.epoch != epoch {
                if !w.entries.is_empty() || w.other_wall_ns > 0 || w.thread_cpu_start.is_some() {
                    w.entries.clear();
                    w.other_wall_ns = 0;
                    w.window_start = None;
                    w.thread_cpu_start = None;
                }
                return None;
            }

            if w.entries.is_empty() {
                if w.other_wall_ns > 0 {
                    w.other_wall_ns = 0;
                    w.window_start = None;
                    w.thread_cpu_start = None;
                }
                return None;
            }

            let Some(cpu_start) = w.thread_cpu_start else {
                w.entries.clear();
                w.other_wall_ns = 0;
                w.window_start = None;
                return None;
            };
            // Thread CPU clock does not advance while parked; reuse cpu_now as baseline.
            w.take_flush(cpu_start, None)
        })
        .ok()
        .flatten();

    if let Some(pending) = pending {
        pending.commit();
    }
}

// -----------------------------------------------------------------------------
// Task-local tag management APIs (safe no-ops outside instrumented tasks)

// glue: swap TASK.topsql_tag after accounting the outgoing slice
fn replace_task_tag_raw(next: Option<Arc<TopSqlTagInner>>) -> Option<Option<Arc<TopSqlTagInner>>> {
    let enabled = is_enabled();
    let res = crate::slice::swap_task_topsql_tag(next, enabled)?;
    if let Some((slice_d, now)) = res.outgoing_slice {
        record_poll_slice(res.prev.as_ref(), slice_d, now);
    }
    Some(res.prev)
}

/// Attach a `TopSqlTaskTag` (or `None`) to the current task and restore the previous tag
/// when the returned [`TopSqlTagGuard`] drops.
///
/// Safe no-op outside an instrumented `ExecPool` task.
// glue: RAII task tag attachment
pub fn attach_task_tag(tag: Option<TopSqlTaskTag>) -> TopSqlTagGuard {
    let next = tag.map(|t| t.inner);
    match replace_task_tag_raw(next) {
        Some(prev) => TopSqlTagGuard { prev, active: true },
        None => TopSqlTagGuard::inactive(),
    }
}

/// Detach any `TopSqlTaskTag` from the current task (accounting its outgoing slice if enabled).
// glue: explicit tag clear
pub fn clear_task_tag() {
    let _ = replace_task_tag_raw(None);
}

/// Return a clone of the current task's `TopSqlTaskTag`, if any.
// glue: task tag reader
pub fn current_task_tag() -> Option<TopSqlTaskTag> {
    crate::slice::current_task_topsql_tag().map(|inner| TopSqlTaskTag { inner })
}

// glue: shared digest attach/fork helper for `attach_sql_digest` and `attach_sql_and_plan_digest`
fn attach_digests_inner(sql_digest: SmallDigest, plan_digest: SmallDigest) -> TopSqlTagGuard {
    if sql_digest.is_empty() {
        return TopSqlTagGuard::inactive();
    }
    // Require an existing process/sampling tag (`attach_process_info` / `attach_task_tag`)
    // so sampling rate `< 100` is never bypassed and background tasks never leak a lazy tag.
    let Some(cur) = crate::slice::current_task_topsql_tag() else {
        return TopSqlTagGuard::inactive();
    };

    let sealed = cur.sealed.load(Ordering::Acquire);
    let can_update_in_place = if sealed {
        false
    } else {
        let mut d = cur.digests.write();
        if d.0.is_empty() || d.0 == sql_digest {
            d.0 = sql_digest;
            d.1 = plan_digest;
            true
        } else {
            false
        }
    };

    if can_update_in_place {
        TopSqlTagGuard::inactive()
    } else {
        let sibling = Arc::new(cur.fork_with_digests((sql_digest, plan_digest)));
        match replace_task_tag_raw(Some(sibling)) {
            Some(prev) => TopSqlTagGuard { prev, active: true },
            None => TopSqlTagGuard::inactive(),
        }
    }
}

/// Attach `sql_digest` to the current task's `TopSqlTaskTag`, returning a [`TopSqlTagGuard`].
///
/// - **Precondition**: callers must establish process/sampling state on the task first via
///   [`attach_process_info`] or [`attach_task_tag`]. If the task has no tag (or `sql_digest`
///   is empty), this is a no-op returning an inactive guard (ensuring sampling rates `< 100`
///   are never bypassed and background tasks cannot leak a tag).
/// - If the task holds an unsealed tag whose `sql_digest` is empty or identical, updates it
///   in place (preserving `tag_id` and child task sharing) and returns an inactive guard so
///   the user statement's labels live until the outer dispatch guard drops.
/// - If the current tag is sealed or carries a different non-empty `sql_digest` (e.g. nested
///   internal SQL inside a user statement, or the next statement in a multi-statement query),
///   accounts the outgoing in-poll slice, installs an unsealed sibling tag with a fresh
///   `tag_id`, and returns an **active** guard that restores the previous tag on drop
///   (mirroring Go's `defer pprof.SetGoroutineLabels(ctx)` at `ExecuteInternal` /
///   `ExecRestrictedSQL` boundaries).
// go: pkg/util/topsql/collector/cpu.go CtxWithSQLDigest L2 (N9 D3 exception #116: task-local TopSqlTaskTag instead of Go pprof goroutine labels)
pub fn attach_sql_digest(sql_digest: SmallDigest) -> TopSqlTagGuard {
    attach_digests_inner(sql_digest, SmallDigest::EMPTY)
}

/// Attach `(sql_digest, plan_digest)` to the current task's `TopSqlTaskTag`, returning a
/// [`TopSqlTagGuard`].
///
/// Follows the same precondition and guard lifecycle as [`attach_sql_digest`]: updates in
/// place (returning an inactive guard) when the current tag is unsealed and matches
/// `sql_digest` (or has an empty `sql_digest`), so already-spawned child tasks inherit the
/// plan digest immediately; forks a sibling tag and returns an active restoring guard
/// otherwise.
// go: pkg/util/topsql/collector/cpu.go CtxWithSQLAndPlanDigest L2 (N9 D3 exception #116: task-local TopSqlTaskTag instead of Go pprof goroutine labels)
pub fn attach_sql_and_plan_digest(
    sql_digest: SmallDigest,
    plan_digest: SmallDigest,
) -> TopSqlTagGuard {
    attach_digests_inner(sql_digest, plan_digest)
}

/// Attach process/statement identity (`conn_id`, `sql_id`, weak `StmtCpuSink`, and
/// snapshotted sampling decision) to the current task. Restored on guard drop.
// go: pkg/util/topsql/collector/cpu.go CtxWithProcessInfo L2 (N9 D3 exception #116: task-local TopSqlTaskTag with Weak StmtCpuSink instead of Go pprof goroutine labels)
pub fn attach_process_info(
    conn_id: u64,
    sql_id: u64,
    stmt_cpu_sink: Option<Arc<dyn StmtCpuSink>>,
    sampled_for_topsql: bool,
    sample_weight: f64,
    account_stmt_cpu: bool,
) -> TopSqlTagGuard {
    let tag = TopSqlTaskTag::new(
        conn_id,
        sql_id,
        stmt_cpu_sink,
        sampled_for_topsql,
        sample_weight,
        account_stmt_cpu,
    );
    attach_task_tag(Some(tag))
}

/// Credit the current statement's unclosed tail in this worker thread's `CPU_WINDOW`
/// (plus the in-flight portion of the current poll) to `StmtCpuSink` **without any
/// syscall**, and seal the tag so later window flushes on any thread never double-credit
/// `StmtCpuSink`.
///
/// Idempotent: calling more than once on the same statement tag is a no-op.
/// Top SQL 1s buckets still receive the exact 10ms `CLOCK_THREAD_CPUTIME_ID` apportioned
/// CPU on flush (zero double-counting).
///
/// Cross-thread boundary: only the calling worker's open window is tail-credited at seal
/// time; under `Topology::Steal` (or on parallel plans whose HashJoin / IndexLookUp child
/// tasks ran on other workers), each remote worker leaves at most one unflushed 10ms
/// window uncredited to `Tidb_cpu_time` when sealed (those windows are still 100%
/// captured into Top SQL 1s buckets when each worker flushes).
// glue: N9 D3 zero-syscall statement tail credit & seal (spec §3.2)
pub fn credit_current_stmt_tail_and_seal() {
    if !is_enabled() {
        return;
    }
    let Some((tag, in_flight)) = crate::slice::take_current_task_tag_and_in_flight() else {
        return;
    };
    if tag.sealed.swap(true, Ordering::AcqRel) {
        return;
    }

    let in_flight_ns = u64::try_from(in_flight.as_nanos()).unwrap_or(u64::MAX);
    let epoch = current_epoch();

    let tail_cpu_ns: u64 = CPU_WINDOW
        .try_with(|cell| {
            let mut slot = cell.borrow_mut();
            let w = slot.get_or_insert_with(|| ThreadCpuWindow::new(epoch));
            let ratio = w.last_cpu_ratio;
            let wall_to_credit = if w.epoch == epoch && w.thread_cpu_start.is_some() {
                w.add_slice(Some(&tag), in_flight_ns);
                if let Some(entry) = w.entries.iter_mut().find(|e| e.tag.tag_id == tag.tag_id) {
                    if !entry.stmt_credited {
                        entry.stmt_credited = true;
                        entry.wall_ns
                    } else {
                        0
                    }
                } else {
                    0
                }
            } else {
                // Mid-poll enable before this thread has a CPU baseline: estimate tail
                // without inserting pre-baseline wall time into `w.entries` or doing a syscall.
                in_flight_ns
            };
            let scaled = (wall_to_credit as f64 * ratio).round();
            if scaled.is_finite() && scaled > 0.0 {
                if scaled >= u64::MAX as f64 {
                    u64::MAX
                } else {
                    scaled as u64
                }
            } else {
                0
            }
        })
        .unwrap_or(0);

    if tail_cpu_ns > 0
        && tag.account_stmt_cpu.load(Ordering::Relaxed)
        && let Some(sink) = tag.stmt_cpu_sink.as_ref()
    {
        sink.merge_tidb_cpu_time(tag.sql_id, Duration::from_nanos(tail_cpu_ns));
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "unit tests: blocking waits on the test thread are fine"
)]
#[cfg(test)]
#[path = "topsql_cpu_tests.rs"]
mod tests;
