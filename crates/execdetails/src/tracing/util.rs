//! go-file: pkg/util/tracing/util.go
//!
//! Lightweight in-process tracing recorder and formatter for `TRACE` (block D14.3, TR-3).
//!
//! Replaces Go's `opentracing` + `basictracer-go` + `appdash` stack with a zero-overhead
//! `Option<SpanHandle>` carrier (`None` outside `TRACE`) while matching Go TiDB v8.5.8's
//! `FORMAT = 'row'`, `FORMAT = 'json'`, and `FORMAT = 'log'` wire outputs, `basictracer`'s
//! 100-log circular buffer, and `client-go`'s TiKV `ExecDetailsV2` child-span synthesis.
//!
//! glue: D14.3 C2 span recorder, appdash JSON / row / log formatters, and TiKV ExecDetailsV2 spans.
//!
//! The region helpers of Go's `pkg/util/tracing/util.go` (execution statistics, D14.0) are ported
//! over the same carrier (mapping rule M-GOCTX: the span a Go `context.Context` holds is the
//! `Option<SpanHandle>` of `ExecCtx` / `tidb_kv::Context` / the session): [`start_region`]
//! (`StartRegion`), [`start_region_ex`] (`StartRegionEx`) and `Drop for RegionGuard`
//! (`Region.End`). `TraceInfoFromContext` / `ContextWithTraceInfo` are methods of
//! `tidb_kv::Context`, which carries the trace info. The rest of `util.go` has no Go caller outside
//! tests or only runs with `opentracing.enable` (block D14.0 spec section 4).

use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration as StdDuration, SystemTime};

use tidb_base::gostd::json::{append_string, append_string_opts, base64_std_encode};
use tidb_base::gostd::time::{
    Duration as GoDuration, Time as GoTime, duration_string, from_system_time,
};

/// Maximum number of finished spans recorded per `TRACE` execution (guards against unbounded
/// memory growth on deeply looped/partitioned queries).
pub const MAX_SPANS_PER_TRACE: usize = 65_536;

/// Maximum number of log records retained per span (`basictracer-go` `DefaultOptions().MaxLogsPerSpan`).
pub const MAX_LOGS_PER_SPAN: usize = 100;

/// Key name for `logutil.Eventf` / `logutil.TraceEventKey` log fields (`"event"`).
pub const TRACE_EVENT_KEY: &str = "event";

/// Maximum byte length per `FORMAT = 'json'` result row (`pkg/executor/trace.go:262`).
pub const JSON_CHUNK_MAX_BYTES: usize = 4096;

/// Monotonic salt mixed into [`RandomState`] when generating 64-bit trace IDs.
static NEXT_TRACE_SEQ: AtomicU64 = AtomicU64::new(1);

// glue: D14.3 random 64-bit trace ID generator
fn random_trace_id() -> u64 {
    let seq = NEXT_TRACE_SEQ.fetch_add(1, Ordering::Relaxed);
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u64(seq);
    let id = hasher.finish();
    if id == 0 { 1 } else { id }
}

/// A single key/value field inside a [`SpanLog`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogField {
    pub key: String,
    pub value: String,
}

impl LogField {
    /// Creates a new key/value log field.
    // glue: D14.3 opentracing log.Field value pair
    pub fn new(key: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            key: key.into(),
            value: value.into(),
        }
    }
}

/// A timestamped log entry attached to a span (`opentracing.LogRecord`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpanLog {
    pub timestamp: SystemTime,
    pub fields: Vec<LogField>,
}

/// A finished span captured by [`SpanRecorder`] (`basictracer.RawSpan`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawSpan {
    pub trace_id: u64,
    pub span_id: u64,
    pub parent_span_id: u64,
    pub operation: String,
    pub start: SystemTime,
    /// Duration in nanoseconds (`time.Duration`).
    pub duration: GoDuration,
    pub tags: BTreeMap<String, String>,
    pub logs: Vec<SpanLog>,
}

#[derive(Debug)]
struct RecorderInner {
    trace_id: u64,
    next_span_id: AtomicU64,
    max_spans: usize,
    spans: Mutex<Vec<RawSpan>>,
}

impl RecorderInner {
    // glue: D14.3 monotonic span ID allocator
    fn alloc_span_id(&self) -> u64 {
        self.next_span_id.fetch_add(1, Ordering::Relaxed)
    }

    // glue: D14.3 bounded finished-span buffer insertion
    fn record(&self, raw: RawSpan) {
        let is_root = raw.parent_span_id == 0;
        let Ok(mut guard) = self.spans.lock() else {
            return;
        };
        if guard.len() < self.max_spans || is_root {
            guard.push(raw);
        }
    }
}

/// Per-`TRACE`-statement collector that owns all recorded [`RawSpan`]s.
#[derive(Clone, Debug)]
pub struct SpanRecorder {
    inner: Arc<RecorderInner>,
}

impl Default for SpanRecorder {
    // glue: D14.3 default SpanRecorder constructor
    fn default() -> Self {
        Self::new()
    }
}

impl SpanRecorder {
    /// Creates a new [`SpanRecorder`] with a fresh non-zero trace ID and default cap
    /// ([`MAX_SPANS_PER_TRACE`]).
    // glue: D14.3 SpanRecorder constructor
    pub fn new() -> Self {
        let trace_id = random_trace_id();
        Self::with_limits(trace_id, MAX_SPANS_PER_TRACE)
    }

    /// Creates a new [`SpanRecorder`] with an explicit `trace_id` (useful for deterministic tests).
    // glue: D14.3 deterministic SpanRecorder constructor
    pub fn with_trace_id(trace_id: u64) -> Self {
        Self::with_limits(trace_id, MAX_SPANS_PER_TRACE)
    }

    /// Creates a new [`SpanRecorder`] with an explicit `trace_id` and span cap.
    // glue: D14.3 SpanRecorder constructor with custom span limit
    pub fn with_limits(trace_id: u64, max_spans: usize) -> Self {
        Self {
            inner: Arc::new(RecorderInner {
                trace_id,
                next_span_id: AtomicU64::new(1),
                max_spans,
                spans: Mutex::new(Vec::new()),
            }),
        }
    }

    /// Returns this recorder's 64-bit trace ID.
    // glue: D14.3 trace ID getter
    pub fn trace_id(&self) -> u64 {
        self.inner.trace_id
    }

    /// Starts a root span (`parent_span_id = 0`) at `SystemTime::now()`.
    // glue: D14.3 root span start
    pub fn start_root(&self, operation: impl Into<String>) -> SpanHandle {
        self.start_root_at(operation, SystemTime::now())
    }

    /// Starts a root span (`parent_span_id = 0`) at an explicit start timestamp.
    // glue: D14.3 root span start with explicit timestamp
    pub fn start_root_at(&self, operation: impl Into<String>, start: SystemTime) -> SpanHandle {
        SpanHandle::new(Arc::clone(&self.inner), 0, operation.into(), start)
    }

    /// Drains and returns all recorded spans in finish order.
    // glue: D14.3 take collected spans
    pub fn take_spans(&self) -> Vec<RawSpan> {
        let Ok(mut guard) = self.inner.spans.lock() else {
            return Vec::new();
        };
        std::mem::take(&mut *guard)
    }

    /// Clones and returns all recorded spans in finish order.
    // glue: D14.3 snapshot collected spans
    pub fn snapshot_spans(&self) -> Vec<RawSpan> {
        let Ok(guard) = self.inner.spans.lock() else {
            return Vec::new();
        };
        guard.clone()
    }
}

#[derive(Debug)]
struct SpanMutable {
    operation: String,
    start: SystemTime,
    tags: BTreeMap<String, String>,
    logs: Vec<SpanLog>,
    num_dropped_logs: usize,
    finished: bool,
}

#[derive(Debug)]
struct SpanState {
    recorder: Arc<RecorderInner>,
    span_id: u64,
    parent_span_id: u64,
    mutable: Mutex<SpanMutable>,
}

/// Cheaply cloneable, thread-safe handle to an active span carried by `ExecCtx` / `tidb_kv::Context`.
///
/// Outside `TRACE`, callers carry `Option<SpanHandle>` = `None` (one pointer, zero allocation).
#[derive(Clone, Debug)]
pub struct SpanHandle {
    state: Arc<SpanState>,
}

impl SpanHandle {
    // glue: D14.3 SpanHandle internal constructor
    fn new(
        recorder: Arc<RecorderInner>,
        parent_span_id: u64,
        operation: String,
        start: SystemTime,
    ) -> Self {
        let span_id = recorder.alloc_span_id();
        Self {
            state: Arc::new(SpanState {
                recorder,
                span_id,
                parent_span_id,
                mutable: Mutex::new(SpanMutable {
                    operation,
                    start,
                    tags: BTreeMap::new(),
                    logs: Vec::new(),
                    num_dropped_logs: 0,
                    finished: false,
                }),
            }),
        }
    }

    /// Returns this span's trace ID.
    // glue: D14.3 span trace ID accessor
    pub fn trace_id(&self) -> u64 {
        self.state.recorder.trace_id
    }

    /// Returns this span's unique ID within its trace.
    // glue: D14.3 span ID accessor
    pub fn span_id(&self) -> u64 {
        self.state.span_id
    }

    /// Returns this span's parent span ID (`0` for root).
    // glue: D14.3 parent span ID accessor
    pub fn parent_span_id(&self) -> u64 {
        self.state.parent_span_id
    }

    /// Starts a child span parented to `self` at `SystemTime::now()`.
    // glue: D14.3 child span creation
    pub fn start_child(&self, operation: impl Into<String>) -> SpanHandle {
        self.start_child_at(operation, SystemTime::now())
    }

    /// Starts a child span parented to `self` at an explicit `start` timestamp.
    // glue: D14.3 child span creation with explicit start time
    pub fn start_child_at(&self, operation: impl Into<String>, start: SystemTime) -> SpanHandle {
        SpanHandle::new(
            Arc::clone(&self.state.recorder),
            self.state.span_id,
            operation.into(),
            start,
        )
    }

    /// Starts a child span wrapped in an RAII [`RegionGuard`] that finishes on drop.
    // glue: D14.3 RAII region start
    pub fn start_region(&self, operation: impl Into<String>) -> RegionGuard {
        RegionGuard {
            handle: Some(self.start_child(operation)),
        }
    }

    /// Updates the span's operation name before finishing.
    // glue: D14.3 opentracing SetOperationName
    pub fn set_operation_name(&self, operation: impl Into<String>) {
        if let Ok(mut m) = self.state.mutable.lock()
            && !m.finished
        {
            m.operation = operation.into();
        }
    }

    /// Sets a string tag on this span.
    // glue: D14.3 opentracing SetTag
    pub fn set_tag(&self, key: impl Into<String>, value: impl Into<String>) {
        if let Ok(mut m) = self.state.mutable.lock()
            && !m.finished
        {
            m.tags.insert(key.into(), value.into());
        }
    }

    /// Records a single `"event"` log entry at `SystemTime::now()` (`logutil.Eventf`).
    // glue: D14.3 logutil.Eventf span event
    pub fn event(&self, msg: impl Into<String>) {
        self.event_at(msg, SystemTime::now());
    }

    /// Records a single `"event"` log entry at an explicit `timestamp`.
    // glue: D14.3 timestamped span event
    pub fn event_at(&self, msg: impl Into<String>, timestamp: SystemTime) {
        self.log_fields(vec![LogField::new(TRACE_EVENT_KEY, msg)], Some(timestamp));
    }

    /// Records a single `key => value` log entry at `SystemTime::now()` (`span.LogKV(k, v)`).
    // glue: D14.3 opentracing LogKV
    pub fn log_kv(&self, key: impl Into<String>, value: impl Into<String>) {
        self.log_fields(vec![LogField::new(key, value)], None);
    }

    /// Records an arbitrary multi-field log record using `basictracer`'s 100-log circular buffer.
    // go-dep: github.com/opentracing/basictracer-go@v1.0.0.spanImpl.LogFields L1
    pub fn log_fields(&self, fields: Vec<LogField>, timestamp: Option<SystemTime>) {
        let ts = timestamp.unwrap_or_else(SystemTime::now);
        let lr = SpanLog {
            timestamp: ts,
            fields,
        };
        let Ok(mut guard) = self.state.mutable.lock() else {
            return;
        };
        let m = &mut *guard;
        if m.finished {
            return;
        }
        append_log_ring(&mut m.logs, &mut m.num_dropped_logs, lr, MAX_LOGS_PER_SPAN);
    }

    /// Finishes the span at `SystemTime::now()`. Idempotent (subsequent calls are no-ops).
    // glue: D14.3 opentracing Span.Finish
    pub fn finish(&self) {
        self.finish_at(SystemTime::now());
    }

    /// Finishes the span at an explicit `finish_time`. Idempotent.
    // glue: D14.3 opentracing Span.FinishWithOptions(FinishTime)
    pub fn finish_at(&self, finish_time: SystemTime) {
        let Ok(mut m) = self.state.mutable.lock() else {
            return;
        };
        if m.finished {
            return;
        }
        let duration = system_time_diff_nanos(finish_time, m.start);
        self.finish_locked(&mut m, duration);
    }

    /// Finishes the span with an explicit signed nanosecond `duration`. Idempotent.
    // glue: D14.3 finish span with explicit duration
    pub fn finish_with_duration(&self, duration: GoDuration) {
        let Ok(mut m) = self.state.mutable.lock() else {
            return;
        };
        if m.finished {
            return;
        }
        self.finish_locked(&mut m, duration);
    }

    // glue: D14.3 finalize span under mutable lock
    fn finish_locked(&self, m: &mut SpanMutable, duration: GoDuration) {
        m.finished = true;
        finalize_log_ring(&mut m.logs, m.num_dropped_logs);
        let raw = RawSpan {
            trace_id: self.state.recorder.trace_id,
            span_id: self.state.span_id,
            parent_span_id: self.state.parent_span_id,
            operation: std::mem::take(&mut m.operation),
            start: m.start,
            duration,
            tags: std::mem::take(&mut m.tags),
            logs: std::mem::take(&mut m.logs),
        };
        self.state.recorder.record(raw);
    }
}

/// Appends `lr` into `logs` using `basictracer-go`'s circular-buffer policy (`span.go:103-116`).
// go-dep: github.com/opentracing/basictracer-go@v1.0.0.spanImpl.appendLog L1
fn append_log_ring(logs: &mut Vec<SpanLog>, num_dropped: &mut usize, lr: SpanLog, max_logs: usize) {
    if max_logs == 0 || logs.len() < max_logs {
        logs.push(lr);
        return;
    }
    let num_old = (max_logs - 1) / 2;
    let num_new = max_logs - num_old;
    let slot = num_old + (*num_dropped % num_new);
    logs[slot] = lr;
    *num_dropped += 1;
}

/// De-circularizes `logs` on span finish and inserts the 3-field dropped-logs marker
/// matching `basictracer-go/span.go:200-220`.
// go-dep: github.com/opentracing/basictracer-go@v1.0.0.spanImpl.FinishWithOptions L1
fn finalize_log_ring(logs: &mut [SpanLog], num_dropped: usize) {
    if num_dropped == 0 || logs.is_empty() {
        return;
    }
    let num_old = (logs.len() - 1) / 2;
    let num_new = logs.len() - num_old;
    let rot = num_dropped % num_new;
    logs[num_old..].rotate_left(rot);

    // Replace the oldest "new" log with the dropped-logs marker, preserving its timestamp.
    let marker_ts = logs[num_old].timestamp;
    let total_dropped = num_dropped + 1;
    logs[num_old] = SpanLog {
        timestamp: marker_ts,
        fields: vec![
            LogField::new("event", "dropped Span logs"),
            LogField::new("dropped_log_count", total_dropped.to_string()),
            LogField::new("component", "basictracer"),
        ],
    };
}

/// RAII guard for a traced region; finishes the span automatically on drop (including early returns
/// and panics). Holds `None` when tracing is inactive (zero allocation).
#[derive(Debug)]
pub struct RegionGuard {
    handle: Option<SpanHandle>,
}

impl RegionGuard {
    /// Creates an inactive no-op [`RegionGuard`].
    // glue: D14.3 no-op RegionGuard when tracing disabled
    pub fn noop() -> Self {
        Self { handle: None }
    }

    /// Returns the active [`SpanHandle`] if tracing is enabled.
    // glue: D14.3 RegionGuard span accessor
    pub fn span(&self) -> Option<&SpanHandle> {
        self.handle.as_ref()
    }

    /// Clones the active [`SpanHandle`] if tracing is enabled.
    // glue: D14.3 RegionGuard span clone helper
    pub fn span_cloned(&self) -> Option<SpanHandle> {
        self.handle.clone()
    }

    /// Explicitly finishes the span before the guard leaves scope.
    // glue: D14.3 early RegionGuard finish
    pub fn finish(mut self) {
        if let Some(h) = self.handle.take() {
            h.finish();
        }
    }
}

impl Drop for RegionGuard {
    /// End marks the end of the traced code region.
    ///
    /// Go calls it as `defer r.End()`; here it runs when the guard is dropped (mapping rule
    /// M-DEFER), also on early return, error and cancellation.
    // go: Region.End L2 (runs from Drop, M-DEFER; only the opentracing span is finished: the runtime/trace region of Go's execution tracer has no Rust counterpart, D14.2 spec section 5.7)
    fn drop(&mut self) {
        if let Some(h) = self.handle.take() {
            h.finish();
        }
    }
}

/// StartRegion provides better API, integrating both opentracing and runtime.trace facilities into one.
/// Recommended usage is
///
/// ```text
/// defer tracing.StartRegion(ctx, "myTracedRegion").End()
/// ```
///
/// `parent` is the span of Go's `ctx` (`opentracing.SpanFromContext`, mapping rule M-GOCTX): a child
/// region of it when it is `Some`, otherwise a zero-cost no-op [`RegionGuard`] (Go's `Region` with a
/// nil `Span`).
// go: StartRegion L2 (the runtime/trace region of Go's execution tracer is not started: it has no Rust counterpart, D14.2 spec section 5.7; the opentracing span is L1 over Option<SpanHandle> [M-GOCTX])
pub fn start_region(parent: Option<&SpanHandle>, operation: impl Into<String>) -> RegionGuard {
    match parent {
        Some(p) => p.start_region(operation),
        None => RegionGuard::noop(),
    }
}

/// StartRegionEx returns Region together with the context.
/// Recommended usage is
///
/// ```text
///     r, ctx := tracing.StartRegionEx(ctx, "myTracedRegion")
///     defer r.End()
/// ```
///
/// Go returns the derived context; Rust returns the span that the derived context carries
/// (mapping rule M-GOCTX): `Some(span)` when the region started a span (Go's
/// `opentracing.ContextWithSpan(ctx, r.Span)`), `None` when the caller keeps its context
/// unchanged.
// go: StartRegionEx L1 [M-GOCTX]
pub fn start_region_ex(
    parent: Option<&SpanHandle>,
    region_type: impl Into<String>,
) -> (RegionGuard, Option<SpanHandle>) {
    let r = start_region(parent, region_type);
    let span = r.span_cloned();
    (r, span)
}

/// Records an `"event"` log if `span` is `Some`; no-op otherwise.
// glue: D14.3 Eventf helper on Option<&SpanHandle>
pub fn event(span: Option<&SpanHandle>, msg: impl Into<String>) {
    if let Some(s) = span {
        s.event(msg);
    }
}

/// Records a `key => value` log if `span` is `Some`; no-op otherwise.
// glue: D14.3 LogKV helper on Option<&SpanHandle>
pub fn log_kv(span: Option<&SpanHandle>, key: impl Into<String>, value: impl Into<String>) {
    if let Some(s) = span {
        s.log_kv(key, value);
    }
}

/// Signed nanosecond difference `end - start`, saturating to `i64::MAX`/`i64::MIN`.
// glue: D14.3 SystemTime nanosecond diff helper
fn system_time_diff_nanos(end: SystemTime, start: SystemTime) -> GoDuration {
    match end.duration_since(start) {
        Ok(d) => i64::try_from(d.as_nanos()).unwrap_or(i64::MAX),
        Err(e) => {
            let d = e.duration();
            i64::try_from(d.as_nanos()).map(|v| -v).unwrap_or(i64::MIN)
        }
    }
}

// glue: D14.3 SystemTime nanosecond add helper
fn system_time_add_nanos(base: SystemTime, nanos: u64) -> SystemTime {
    base.checked_add(StdDuration::from_nanos(nanos))
        .unwrap_or(base)
}

// ---------------------------------------------------------------------------
// Tree reconstruction (shared by FORMAT = 'row' and FORMAT = 'json')
// ---------------------------------------------------------------------------

struct TraceTreeNode<'a> {
    span: &'a RawSpan,
    children: Vec<TraceTreeNode<'a>>,
}

/// Reconstructs one or more trace trees from flat [`RawSpan`]s by `parent_span_id`.
///
/// Spans whose `parent_span_id` is missing (or would form a cycle) fall back to the first root
/// span (`parent_span_id == 0`), matching `trace-spec.md` §4.5.
// glue: D14.3 parent-child trace tree builder
fn build_trace_trees(spans: &[RawSpan]) -> Vec<TraceTreeNode<'_>> {
    if spans.is_empty() {
        return Vec::new();
    }

    let mut id_to_idx: HashMap<u64, usize> = HashMap::with_capacity(spans.len());
    for (idx, sp) in spans.iter().enumerate() {
        id_to_idx.entry(sp.span_id).or_insert(idx);
    }

    let mut roots: Vec<usize> = Vec::new();
    for (idx, sp) in spans.iter().enumerate() {
        if sp.parent_span_id == 0 {
            roots.push(idx);
        }
    }
    let fallback_root = roots.first().copied();

    let mut child_indices: Vec<Vec<usize>> = vec![Vec::new(); spans.len()];
    let mut extra_roots: Vec<usize> = Vec::new();

    for (idx, sp) in spans.iter().enumerate() {
        if sp.parent_span_id == 0 {
            continue;
        }
        if let Some(&parent_idx) = id_to_idx.get(&sp.parent_span_id)
            && parent_idx != idx
        {
            child_indices[parent_idx].push(idx);
        } else if let Some(root_idx) = fallback_root
            && root_idx != idx
        {
            child_indices[root_idx].push(idx);
        } else {
            extra_roots.push(idx);
        }
    }

    let mut visited = HashSet::with_capacity(spans.len());
    let mut out = Vec::with_capacity(roots.len() + extra_roots.len());

    for root_idx in roots.into_iter().chain(extra_roots) {
        if let Some(node) = materialize_node(root_idx, spans, &child_indices, &mut visited) {
            out.push(node);
        }
    }

    // Any disconnected cycle not reached from roots is attached to the first root (or emitted).
    for idx in 0..spans.len() {
        if !visited.contains(&idx)
            && let Some(node) = materialize_node(idx, spans, &child_indices, &mut visited)
        {
            if let Some(first) = out.first_mut() {
                first.children.push(node);
            } else {
                out.push(node);
            }
        }
    }

    out
}

// glue: D14.3 recursive cycle-safe trace tree materializer
fn materialize_node<'a>(
    idx: usize,
    spans: &'a [RawSpan],
    child_indices: &[Vec<usize>],
    visited: &mut HashSet<usize>,
) -> Option<TraceTreeNode<'a>> {
    if !visited.insert(idx) {
        return None;
    }
    let mut children = Vec::with_capacity(child_indices[idx].len());
    for &c_idx in &child_indices[idx] {
        if let Some(child) = materialize_node(c_idx, spans, child_indices, visited) {
            children.push(child);
        }
    }
    Some(TraceTreeNode {
        span: &spans[idx],
        children,
    })
}

// ---------------------------------------------------------------------------
// FORMAT = 'row' (pkg/executor/trace.go:dfsTree)
// ---------------------------------------------------------------------------

/// One output row of `TRACE [FORMAT = 'row']` (`operation`, `startTS`, `duration`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceRow {
    pub operation: String,
    pub start_ts: String,
    pub duration: String,
}

/// Formats `spans` into `TRACE [FORMAT = 'row']` rows matching Go `pkg/executor/trace.go:dfsTree`.
///
/// - Tree indentation: root `""` -> children prefix `"  "`, non-last `"├─"` / `"│ "`,
///   last `"└─"` / `"  "`.
/// - Children are sorted ascending by `start` timestamp.
/// - `start_ts` is formatted in `gostd::time::local()` truncated to microseconds
///   (`HH:MM:SS.ffffff`, matching Go `time.Time.Format("15:04:05.000000")`).
/// - `duration` uses `gostd::time::duration_string`.
// glue: D14.3 FORMAT='row' dfsTree projection
pub fn build_row_tree(spans: &[RawSpan]) -> Vec<TraceRow> {
    let mut trees = build_trace_trees(spans);
    let Some(root) = trees.first_mut() else {
        return Vec::new();
    };
    let mut rows = Vec::with_capacity(spans.len());
    dfs_row_tree(root, "", false, &mut rows);
    rows
}

// glue: D14.3 recursive FORMAT='row' DFS formatter
fn dfs_row_tree(
    node: &mut TraceTreeNode<'_>,
    prefix: &str,
    is_last: bool,
    rows: &mut Vec<TraceRow>,
) {
    let (new_prefix, suffix) = if prefix.is_empty() {
        (format!("{prefix}  "), "")
    } else if !is_last {
        (format!("{prefix}│ "), "├─")
    } else {
        (format!("{prefix}  "), "└─")
    };

    let start_local = from_system_time(node.span.start);
    let (hour, min, sec) = start_local.clock();
    let usec = start_local.nanosecond() / 1_000;
    let start_ts = format!("{hour:02}:{min:02}:{sec:02}.{usec:06}");
    let duration = duration_string(node.span.duration);

    rows.push(TraceRow {
        operation: format!("{prefix}{suffix}{}", node.span.operation),
        start_ts,
        duration,
    });

    node.children.sort_by_key(|c| c.span.start);
    let len = node.children.len();
    for (i, child) in node.children.iter_mut().enumerate() {
        dfs_row_tree(child, &new_prefix, i + 1 == len, rows);
    }
}

// ---------------------------------------------------------------------------
// FORMAT = 'json' (appdash []*appdash.Trace JSON + 4096-byte row chunking)
// ---------------------------------------------------------------------------

/// Encodes `spans` into Go `json.Marshal([]*appdash.Trace)` wire format.
///
/// Exact schema parity with `sourcegraph.com/sourcegraph/appdash` + `appdash/opentracing`:
/// - Empty input encodes as `null`.
/// - `ID`: `{"Trace":"%016x","Span":"%016x","Parent":"%016x"}`.
/// - `Annotations` order:
///   1. `Name` (base64), `_schema:name` (`null`)
///   2. For each log: `Msg` (base64 of `materializeWithJSON`), `Time` (base64 of RFC3339Nano in
///      local TZ), `_schema:log` (`null`)
///   3. Tags (`key`, base64 of value) in deterministic key order
///   4. `Span.Start` (base64 of RFC3339Nano), `Span.End` (base64 of RFC3339Nano),
///      `_schema:Timespan` (`null`)
/// - `Sub`: `null` for leaf nodes, `[...]` otherwise.
// go-dep: sourcegraph.com/sourcegraph/appdash/opentracing.Recorder.RecordSpan L2
pub fn encode_appdash_json(spans: &[RawSpan]) -> Vec<u8> {
    let trees = build_trace_trees(spans);
    if trees.is_empty() {
        return b"null".to_vec();
    }
    let mut out = String::with_capacity(spans.len().saturating_mul(256));
    out.push('[');
    for (i, tree) in trees.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        encode_trace_node(&mut out, tree);
    }
    out.push(']');
    out.into_bytes()
}

// glue: D14.3 recursive appdash JSON node encoder
fn encode_trace_node(out: &mut String, node: &TraceTreeNode<'_>) {
    let sp = node.span;
    out.push_str("{\"ID\":{\"Trace\":\"");
    push_hex16(out, sp.trace_id);
    out.push_str("\",\"Span\":\"");
    push_hex16(out, sp.span_id);
    out.push_str("\",\"Parent\":\"");
    push_hex16(out, sp.parent_span_id);
    out.push_str("\"},\"Annotations\":[");

    let mut first_ann = true;

    // 1. SpanNameEvent
    push_annotation_bytes(out, &mut first_ann, "Name", sp.operation.as_bytes());
    push_annotation_null(out, &mut first_ann, "_schema:name");

    // 2. Log events (materializeWithJSON + LogWithTimestamp)
    for log in &sp.logs {
        let msg = materialize_log_with_json(&log.fields);
        let ts_bytes = format_rfc3339_nano_local(log.timestamp);
        push_annotation_bytes(out, &mut first_ann, "Msg", msg.as_bytes());
        push_annotation_bytes(out, &mut first_ann, "Time", &ts_bytes);
        push_annotation_null(out, &mut first_ann, "_schema:log");
    }

    // 3. Tags
    for (k, v) in &sp.tags {
        push_annotation_bytes(out, &mut first_ann, k, v.as_bytes());
    }

    // 4. Timespan event
    let start_go = from_system_time(sp.start);
    let end_go = start_go.add(sp.duration);
    let mut start_buf = Vec::with_capacity(40);
    start_go.append_format_rfc3339_nano(&mut start_buf);
    let mut end_buf = Vec::with_capacity(40);
    end_go.append_format_rfc3339_nano(&mut end_buf);
    push_annotation_bytes(out, &mut first_ann, "Span.Start", &start_buf);
    push_annotation_bytes(out, &mut first_ann, "Span.End", &end_buf);
    push_annotation_null(out, &mut first_ann, "_schema:Timespan");

    out.push_str("],\"Sub\":");
    if node.children.is_empty() {
        out.push_str("null");
    } else {
        out.push('[');
        for (i, child) in node.children.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            encode_trace_node(out, child);
        }
        out.push(']');
    }
    out.push('}');
}

// glue: D14.3 16-digit lowercase hex span ID formatter
fn push_hex16(out: &mut String, id: u64) {
    use std::fmt::Write as _;
    let _ = write!(out, "{id:016x}");
}

// glue: D14.3 appdash base64 annotation encoder
fn push_annotation_bytes(out: &mut String, first: &mut bool, key: &str, value: &[u8]) {
    if !*first {
        out.push(',');
    }
    *first = false;
    out.push_str("{\"Key\":");
    append_string(out, key);
    out.push_str(",\"Value\":\"");
    out.push_str(&base64_std_encode(value));
    out.push_str("\"}");
}

// glue: D14.3 appdash null annotation encoder
fn push_annotation_null(out: &mut String, first: &mut bool, key: &str) {
    if !*first {
        out.push(',');
    }
    *first = false;
    out.push_str("{\"Key\":");
    append_string(out, key);
    out.push_str(",\"Value\":null}");
}

// glue: D14.3 RFC3339Nano local-TZ timestamp formatter
fn format_rfc3339_nano_local(st: SystemTime) -> Vec<u8> {
    let mut buf = Vec::with_capacity(40);
    from_system_time(st).append_format_rfc3339_nano(&mut buf);
    buf
}

/// Matches `appdash/opentracing/json.go:materializeWithJSON`.
///
/// If the fields collapse to a single `"event"` key, returns its value verbatim; otherwise
/// marshals the sorted `map[string]string` with Go `json.Marshal` (`escape_html = true`).
// go-dep: sourcegraph.com/sourcegraph/appdash/opentracing.materializeWithJSON L1
fn materialize_log_with_json(fields: &[LogField]) -> String {
    let mut map: BTreeMap<&str, &str> = BTreeMap::new();
    for f in fields {
        map.insert(&f.key, &f.value);
    }
    if map.len() == 1
        && let Some(&ev) = map.get(TRACE_EVENT_KEY)
    {
        return ev.to_owned();
    }
    let mut out = String::new();
    out.push('{');
    for (i, (k, v)) in map.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        append_string_opts(&mut out, k, true);
        out.push(':');
        append_string_opts(&mut out, v, true);
    }
    out.push('}');
    out
}

/// Splits `data` into byte chunks of at most `max_row_len` bytes, matching Go
/// `pkg/executor/trace.go:262-267` (always produces at least one trailing chunk, even when empty).
// glue: D14.3 FORMAT='json' 4096-byte row splitter
pub fn split_json_chunks(mut data: &[u8], max_row_len: usize) -> Vec<Vec<u8>> {
    let cap = max_row_len.max(1);
    let mut chunks = Vec::with_capacity(data.len() / cap + 1);
    while data.len() > cap {
        chunks.push(data[..cap].to_vec());
        data = &data[cap..];
    }
    chunks.push(data.to_vec());
    chunks
}

// ---------------------------------------------------------------------------
// FORMAT = 'log' (pkg/executor/trace.go:generateLogResult)
// ---------------------------------------------------------------------------

/// One output row of `TRACE FORMAT = 'log'` (`time`, `event`, `tags`, `spanName`).
#[derive(Clone, Debug, PartialEq)]
pub struct TraceLogRow {
    pub time: GoTime,
    pub event: String,
    pub tags: String,
    pub span_name: String,
}

/// Rounds a [`GoTime`] to microsecond precision using Go `types.FromGoTime` (`+500ns` half-up).
// glue: D14.3 FromGoTime +500ns microsecond rounding helper
pub fn round_go_time_micros(t: &GoTime) -> GoTime {
    t.add(500).truncate(1_000)
}

/// Formats `spans` into `TRACE FORMAT = 'log'` rows matching Go
/// `pkg/executor/trace.go:generateLogResult`.
///
/// - Emits `"--- start span <op> ----"` with empty `tags` for every span.
/// - Emits one row per log field whose key equals [`TRACE_EVENT_KEY`] (`"event"`), skipping
///   non-`"event"` fields such as `LogKV("sql", ...)`.
/// - Formats non-empty `tags` in Go `fmt.Sprintf("%v", map)` syntax (`map[k1:v1 k2:v2]`).
/// - Returns unrounded nanosecond [`GoTime`] values; callers converting to `TIMESTAMP(6)`
///   must apply [`round_go_time_micros`] (matching Go `types.FromGoTime` `+500ns` rounding).
// glue: D14.3 FORMAT='log' generateLogResult projection
pub fn build_log_rows(spans: &[RawSpan]) -> Vec<TraceLogRow> {
    let mut rows = Vec::with_capacity(spans.len());
    for span in spans {
        rows.push(TraceLogRow {
            time: from_system_time(span.start),
            event: format!("--- start span {} ----", span.operation),
            tags: String::new(),
            span_name: span.operation.clone(),
        });

        let tags = format_go_tags(&span.tags);
        for log in &span.logs {
            for field in &log.fields {
                if field.key == TRACE_EVENT_KEY {
                    rows.push(TraceLogRow {
                        time: from_system_time(log.timestamp),
                        event: field.value.clone(),
                        tags: tags.clone(),
                        span_name: span.operation.clone(),
                    });
                }
            }
        }
    }
    rows
}

// glue: D14.3 Go fmt.Sprintf("%v", map) tag formatter
fn format_go_tags(tags: &BTreeMap<String, String>) -> String {
    if tags.is_empty() {
        return String::new();
    }
    let mut out = String::from("map[");
    for (i, (k, v)) in tags.iter().enumerate() {
        if i > 0 {
            out.push(' ');
        }
        out.push_str(k);
        out.push(':');
        out.push_str(v);
    }
    out.push(']');
    out
}

// ---------------------------------------------------------------------------
// TiKV ExecDetailsV2 -> child spans (client-go/v2/internal/client/client.go:826-963)
// ---------------------------------------------------------------------------

/// Plain representation of `kvrpcpb.TimeDetailV2` for TiKV span synthesis.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TikvTimeDetailV2 {
    pub total_rpc_wall_time_ns: u64,
    pub wait_wall_time_ns: u64,
    pub process_wall_time_ns: u64,
    pub process_suspend_wall_time_ns: u64,
}

/// Plain representation of deprecated `kvrpcpb.TimeDetail` fallback.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TikvTimeDetailOld {
    pub total_rpc_wall_time_ns: u64,
    pub wait_wall_time_ms: u64,
    pub process_wall_time_ms: u64,
}

/// Plain representation of `kvrpcpb.ScanDetailV2` timing fields.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TikvScanDetailV2 {
    pub get_snapshot_nanos: u64,
    pub rocksdb_block_read_nanos: u64,
}

/// Plain representation of `kvrpcpb.WriteDetail` timing fields.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TikvWriteDetail {
    pub store_batch_wait_nanos: u64,
    pub propose_send_wait_nanos: u64,
    pub persist_log_nanos: u64,
    pub raft_db_write_leader_wait_nanos: u64,
    pub raft_db_sync_log_nanos: u64,
    pub raft_db_write_memtable_nanos: u64,
    pub commit_log_nanos: u64,
    pub apply_batch_wait_nanos: u64,
    pub apply_log_nanos: u64,
    pub apply_mutex_lock_nanos: u64,
    pub apply_write_leader_wait_nanos: u64,
    pub apply_write_wal_nanos: u64,
    pub apply_write_memtable_nanos: u64,
}

/// Proto-independent input extracted from `kvrpcpb.ExecDetailsV2` for TiKV span synthesis.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TikvExecDetailsV2 {
    pub time_detail_v2: Option<TikvTimeDetailV2>,
    pub time_detail: Option<TikvTimeDetailOld>,
    pub scan_detail_v2: Option<TikvScanDetailV2>,
    pub write_detail: Option<TikvWriteDetail>,
}

struct TikvSpanNode {
    name: &'static str,
    dur: u64,
    is_async: bool,
    children: Vec<TikvSpanNode>,
}

impl TikvSpanNode {
    // glue: D14.3 TiKV leaf span node constructor
    fn leaf(name: &'static str, dur: u64) -> Self {
        Self {
            name,
            dur,
            is_async: false,
            children: Vec::new(),
        }
    }

    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb/internal/client.spanInfo.calcDur L1
    fn calc_dur(&mut self) -> u64 {
        if self.dur == 0 {
            let mut sum = 0u64;
            for child in &mut self.children {
                if child.is_async {
                    continue;
                }
                sum = sum.saturating_add(child.calc_dur());
            }
            self.dur = sum;
        }
        self.dur
    }

    // go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb/internal/client.spanInfo.addTo L2
    fn add_to(&mut self, parent: &SpanHandle, start: SystemTime) -> SystemTime {
        let dur = self.calc_dur();
        if dur == 0 {
            return start;
        }
        let end = system_time_add_nanos(start, dur);
        let span = parent.start_child_at(self.name, start);
        let mut t = start;
        for child in &mut self.children {
            t = child.add_to(&span, t);
        }
        span.finish_at(end);
        // Note: Go client-go calls `span.SetTag("async", "true")` after `FinishWithOptions`
        // (`internal/client/client.go:868-870`), where basictracer has already passed the
        // `RawSpan` (with `Tags == nil`) to the recorder (`basictracer-go/span.go:87-88`).
        // Consequently, `tikv.PersistLog` never carries an `async` tag in Go's trace output;
        // `is_async` only suppresses advancing the sibling cursor and parent duration sum.
        if self.is_async { start } else { end }
    }
}

/// Synthesizes `tikv.RPC` and its child spans (`tikv.Wait`, `tikv.GetSnapshot`, `tikv.Process`,
/// `tikv.RocksDBBlockRead`, `tikv.Suspend`, `tikv.AsyncWrite`, ...) under `parent` starting at
/// `start`, matching `client-go/v2/internal/client/client.go:buildSpanInfoFromResp`.
///
/// Returns the advanced end timestamp (or `start` unchanged if no non-zero TiKV spans exist).
// go-dep: github.com/tikv/client-go/v2@v2.0.8-0.20260803075849-c3b50791b9fb/internal/client.buildSpanInfoFromResp L1
pub fn record_tikv_spans_from_exec_details_v2(
    parent: &SpanHandle,
    start: SystemTime,
    details: &TikvExecDetailsV2,
) -> SystemTime {
    const NS_PER_MS: u64 = 1_000_000;

    let (mut span_rpc, mut span_wait, mut span_process) = if let Some(td) = details.time_detail_v2 {
        (
            TikvSpanNode::leaf("tikv.RPC", td.total_rpc_wall_time_ns),
            TikvSpanNode::leaf("tikv.Wait", td.wait_wall_time_ns),
            TikvSpanNode::leaf("tikv.Process", td.process_wall_time_ns),
        )
    } else if let Some(td_old) = details.time_detail {
        (
            TikvSpanNode::leaf("tikv.RPC", td_old.total_rpc_wall_time_ns),
            TikvSpanNode::leaf(
                "tikv.Wait",
                td_old.wait_wall_time_ms.saturating_mul(NS_PER_MS),
            ),
            TikvSpanNode::leaf(
                "tikv.Process",
                td_old.process_wall_time_ms.saturating_mul(NS_PER_MS),
            ),
        )
    } else {
        return start;
    };

    if let Some(sd) = details.scan_detail_v2 {
        span_wait.children.push(TikvSpanNode::leaf(
            "tikv.GetSnapshot",
            sd.get_snapshot_nanos,
        ));
        if details.write_detail.is_none() {
            span_process.children.push(TikvSpanNode::leaf(
                "tikv.RocksDBBlockRead",
                sd.rocksdb_block_read_nanos,
            ));
        }
    }

    span_rpc.children.push(span_wait);
    span_rpc.children.push(span_process);

    if let Some(td) = details.time_detail_v2 {
        span_rpc.children.push(TikvSpanNode::leaf(
            "tikv.Suspend",
            td.process_suspend_wall_time_ns,
        ));
    }

    if let Some(wd) = details.write_detail {
        let span_persist = TikvSpanNode {
            name: "tikv.PersistLog",
            dur: wd.persist_log_nanos,
            is_async: true,
            children: vec![
                TikvSpanNode::leaf("tikv.RaftDBWriteWait", wd.raft_db_write_leader_wait_nanos),
                TikvSpanNode::leaf("tikv.RaftDBWriteWAL", wd.raft_db_sync_log_nanos),
                TikvSpanNode::leaf("tikv.RaftDBWriteMemtable", wd.raft_db_write_memtable_nanos),
            ],
        };
        let span_apply = TikvSpanNode {
            name: "tikv.ApplyLog",
            dur: wd.apply_log_nanos,
            is_async: false,
            children: vec![
                TikvSpanNode::leaf("tikv.ApplyMutexLock", wd.apply_mutex_lock_nanos),
                TikvSpanNode::leaf(
                    "tikv.ApplyWriteLeaderWait",
                    wd.apply_write_leader_wait_nanos,
                ),
                TikvSpanNode::leaf("tikv.ApplyWriteWAL", wd.apply_write_wal_nanos),
                TikvSpanNode::leaf("tikv.ApplyWriteMemtable", wd.apply_write_memtable_nanos),
            ],
        };
        let span_async_write = TikvSpanNode {
            name: "tikv.AsyncWrite",
            dur: 0,
            is_async: false,
            children: vec![
                TikvSpanNode::leaf("tikv.StoreBatchWait", wd.store_batch_wait_nanos),
                TikvSpanNode::leaf("tikv.ProposeSendWait", wd.propose_send_wait_nanos),
                span_persist,
                TikvSpanNode::leaf("tikv.CommitLog", wd.commit_log_nanos),
                TikvSpanNode::leaf("tikv.ApplyBatchWait", wd.apply_batch_wait_nanos),
                span_apply,
            ],
        };
        span_rpc.children.push(span_async_write);
    }

    span_rpc.add_to(parent, start)
}

/// Converts a UNIX epoch `(secs, nanos)` into a [`SystemTime`].
#[cfg(test)]
fn unix_sys_time(secs: u64, nanos: u32) -> SystemTime {
    std::time::UNIX_EPOCH + StdDuration::new(secs, nanos)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::gostd::json::base64_std_decode;

    #[test]
    fn test_region_guard_raii_and_idempotent_finish() {
        let rec = SpanRecorder::with_trace_id(0x42);
        let t0 = unix_sys_time(1_700_000_000, 0);
        let root = rec.start_root_at("trace", t0);
        {
            let guard = start_region(Some(&root), "child_a");
            event(guard.span(), "ev_a");
            log_kv(guard.span(), "sql", "SELECT 1");
            // Explicit drop via scope exit finishes once.
        }
        // No-op guard when None
        let noop = start_region(None, "ignored");
        assert!(noop.span().is_none());
        noop.finish();

        root.finish_at(unix_sys_time(1_700_000_000, 5_000_000));
        // Second finish is a no-op
        root.finish_at(unix_sys_time(1_700_000_000, 9_000_000));

        let spans = rec.take_spans();
        assert_eq!(spans.len(), 2);
        assert_eq!(spans[0].operation, "child_a");
        assert_eq!(spans[0].parent_span_id, root.span_id());
        assert_eq!(spans[0].logs.len(), 2);
        assert_eq!(spans[1].operation, "trace");
        assert_eq!(spans[1].duration, 5_000_000);
    }

    /// `StartRegionEx`: the region's span is the one the derived context carries, and the
    /// children started from it nest under it (Go's `TestTreeRelationship` shape over the Rust
    /// carrier). Without a parent span the region is a no-op and the context stays unchanged.
    #[test]
    fn test_start_region_ex_returns_the_span_of_the_derived_context() {
        let rec = SpanRecorder::with_trace_id(0x43);
        let root = rec.start_root("trace");
        {
            let (r1, ctx1) = start_region_ex(Some(&root), "parent");
            let ctx1 = ctx1.expect("a region under a span starts a span");
            assert_eq!(ctx1.span_id(), r1.span().expect("span").span_id());
            assert_eq!(ctx1.parent_span_id(), root.span_id());
            let (r2, ctx2) = start_region_ex(Some(&ctx1), "child");
            let ctx2 = ctx2.expect("nested span");
            assert_eq!(ctx2.parent_span_id(), ctx1.span_id());
            drop(r2);
            drop(r1);
        }
        root.finish();
        let ops: Vec<_> = rec
            .take_spans()
            .into_iter()
            .map(|s| (s.operation, s.parent_span_id))
            .collect();
        assert_eq!(ops.len(), 3);
        assert_eq!(ops[0].0, "child");
        assert_eq!(ops[1], ("parent".to_owned(), root.span_id()));
        assert_eq!(ops[2], ("trace".to_owned(), 0));

        let (noop, ctx) = start_region_ex(None, "ignored");
        assert!(noop.span().is_none());
        assert!(ctx.is_none());
    }

    /// `defer r.End()` becomes `Drop for RegionGuard`: the span is finished when the function
    /// returns early with an error and when its future is dropped before completion
    /// (cancellation).
    #[test]
    fn test_region_end_runs_on_early_return_and_cancellation() {
        use std::future::Future as _;
        fn traced(parent: &SpanHandle, fail: bool) -> Result<(), &'static str> {
            let (_r, _ctx) = start_region_ex(Some(parent), "traced");
            if fail {
                return Err("early return");
            }
            Ok(())
        }
        let rec = SpanRecorder::with_trace_id(0x44);
        let root = rec.start_root("trace");
        assert_eq!(traced(&root, true), Err("early return"));
        assert_eq!(traced(&root, false), Ok(()));
        let parent = root.clone();
        let fut = async move {
            let (_r, _ctx) = start_region_ex(Some(&parent), "cancelled");
            std::future::pending::<()>().await;
        };
        let mut fut = Box::pin(fut);
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        assert!(fut.as_mut().poll(&mut cx).is_pending());
        drop(fut);
        let ops: Vec<_> = rec.take_spans().into_iter().map(|s| s.operation).collect();
        assert_eq!(ops, ["traced", "traced", "cancelled"]);
    }

    #[test]
    fn test_span_cap_preserves_root_span() {
        let rec = SpanRecorder::with_limits(7, 3);
        let t0 = unix_sys_time(1_700_000_000, 0);
        let root = rec.start_root_at("trace", t0);
        for i in 0..10 {
            let c = root.start_child_at(format!("c{i}"), t0);
            c.finish_with_duration(100);
        }
        root.finish_with_duration(1_000);
        let spans = rec.take_spans();
        // 3 children + 1 root preserved
        assert_eq!(spans.len(), 4);
        assert_eq!(spans.last().unwrap().operation, "trace");
    }

    #[test]
    fn test_basictracer_100_log_ring_buffer_exact_and_overflow() {
        // Case 1: exactly 100 logs -> no drop marker
        let rec1 = SpanRecorder::with_trace_id(1);
        let s1 = rec1.start_root_at("s1", unix_sys_time(1_700_000_000, 0));
        for i in 0..100u32 {
            s1.event_at(format!("m{i}"), unix_sys_time(1_700_000_000, i * 1_000));
        }
        s1.finish_with_duration(100_000);
        let spans1 = rec1.take_spans();
        assert_eq!(spans1[0].logs.len(), 100);
        assert_eq!(spans1[0].logs[0].fields[0].value, "m0");
        assert_eq!(spans1[0].logs[99].fields[0].value, "m99");

        // Case 2: 101 logs -> numOld = 49, numNew = 51, numDropped = 1 -> total_dropped = 2
        // Preserves m0..m48, replaces slot 49 (which holds m50 after rotate_left(1)) with marker
        // keeping m50's timestamp, followed by m51..m100.
        let rec2 = SpanRecorder::with_trace_id(2);
        let s2 = rec2.start_root_at("s2", unix_sys_time(1_700_000_000, 0));
        for i in 0..101u32 {
            s2.event_at(format!("m{i}"), unix_sys_time(1_700_000_000, i * 1_000));
        }
        s2.finish_with_duration(200_000);
        let logs2 = &rec2.take_spans()[0].logs;
        assert_eq!(logs2.len(), 100);
        assert_eq!(logs2[0].fields[0].value, "m0");
        assert_eq!(logs2[48].fields[0].value, "m48");
        assert_eq!(logs2[49].timestamp, unix_sys_time(1_700_000_000, 50_000));
        assert_eq!(
            logs2[49].fields,
            vec![
                LogField::new("event", "dropped Span logs"),
                LogField::new("dropped_log_count", "2"),
                LogField::new("component", "basictracer"),
            ]
        );
        assert_eq!(logs2[50].fields[0].value, "m51");
        assert_eq!(logs2[99].fields[0].value, "m100");

        // Case 3: 250 logs -> multiple wraparounds: numDropped = 150 -> total_dropped = 151
        // Kept new logs before marker replacement: m199..m249 (51 logs); m199 becomes marker
        // keeping m199's timestamp, followed by m200..m249 (50 logs).
        let rec3 = SpanRecorder::with_trace_id(3);
        let s3 = rec3.start_root_at("s3", unix_sys_time(1_700_000_000, 0));
        for i in 0..250u32 {
            s3.event_at(format!("m{i}"), unix_sys_time(1_700_000_000, i * 1_000));
        }
        s3.finish_with_duration(300_000);
        let logs3 = &rec3.take_spans()[0].logs;
        assert_eq!(logs3.len(), 100);
        assert_eq!(logs3[48].fields[0].value, "m48");
        assert_eq!(logs3[49].timestamp, unix_sys_time(1_700_000_000, 199_000));
        assert_eq!(
            logs3[49].fields[1],
            LogField::new("dropped_log_count", "151")
        );
        assert_eq!(logs3[50].fields[0].value, "m200");
        assert_eq!(logs3[99].fields[0].value, "m249");
    }

    #[test]
    fn test_appdash_json_schema_orphan_and_html_escape() {
        assert_eq!(encode_appdash_json(&[]), b"null");

        let t0 = unix_sys_time(1_700_000_000, 123_456_789);
        let t1 = unix_sys_time(1_700_000_000, 124_000_000);
        let spans = vec![
            RawSpan {
                trace_id: 0x1a,
                span_id: 1,
                parent_span_id: 0,
                operation: "trace".to_owned(),
                start: t0,
                duration: 2_000_000,
                tags: BTreeMap::from([("k".to_owned(), String::new())]),
                logs: vec![
                    SpanLog {
                        timestamp: t1,
                        fields: vec![LogField::new("event", "plain <msg>")],
                    },
                    SpanLog {
                        timestamp: t1,
                        fields: vec![
                            LogField::new("sql", "SELECT a<b & c>d"),
                            LogField::new("event", "multi"),
                        ],
                    },
                ],
            },
            // Orphan whose parent 999 does not exist -> attached to root "trace"
            RawSpan {
                trace_id: 0x1a,
                span_id: 2,
                parent_span_id: 999,
                operation: "orphan".to_owned(),
                start: t1,
                duration: 500_000,
                tags: BTreeMap::new(),
                logs: Vec::new(),
            },
        ];

        let json_bytes = encode_appdash_json(&spans);
        let v: serde_json::Value = serde_json::from_slice(&json_bytes).expect("valid JSON");
        let arr = v.as_array().expect("top-level array");
        assert_eq!(arr.len(), 1);
        let root = &arr[0];
        assert_eq!(root["ID"]["Trace"], "000000000000001a");
        assert_eq!(root["ID"]["Span"], "0000000000000001");
        assert_eq!(root["ID"]["Parent"], "0000000000000000");

        let anns = root["Annotations"].as_array().expect("annotations array");
        let keys: Vec<&str> = anns.iter().map(|a| a["Key"].as_str().unwrap()).collect();
        assert_eq!(
            keys,
            vec![
                "Name",
                "_schema:name",
                "Msg",
                "Time",
                "_schema:log",
                "Msg",
                "Time",
                "_schema:log",
                "k",
                "Span.Start",
                "Span.End",
                "_schema:Timespan",
            ]
        );
        // _schema:* values are JSON null
        assert!(anns[1]["Value"].is_null());
        assert!(anns[4]["Value"].is_null());
        assert!(anns[7]["Value"].is_null());
        assert!(anns[11]["Value"].is_null());
        // Empty tag value is empty base64 string "", NOT null
        assert_eq!(anns[8]["Value"], "");

        let decode = |idx: usize| -> String {
            let b64 = anns[idx]["Value"].as_str().unwrap();
            String::from_utf8(base64_std_decode(b64.as_bytes()).unwrap()).unwrap()
        };
        assert_eq!(decode(0), "trace");
        // Single "event" key unwrapped verbatim (not JSON-quoted)
        assert_eq!(decode(2), "plain <msg>");
        // Multi-field log uses Go json.Marshal sorted keys + escape_html=true
        assert_eq!(
            decode(5),
            r#"{"event":"multi","sql":"SELECT a\u003cb \u0026 c\u003ed"}"#
        );

        // RFC3339Nano matches local TZ formatting
        let start_str = decode(9);
        let mut expected_start = Vec::new();
        from_system_time(t0).append_format_rfc3339_nano(&mut expected_start);
        assert_eq!(start_str.as_bytes(), expected_start.as_slice());
        if std::env::var("TZ").as_deref() == Ok("Asia/Tokyo") {
            assert!(
                start_str.ends_with("+09:00"),
                "expected +09:00 under TZ=Asia/Tokyo, got {start_str}"
            );
        }

        // Orphan attached under Sub; leaf Sub is null
        let subs = root["Sub"].as_array().expect("root has Sub");
        assert_eq!(subs.len(), 1);
        assert_eq!(subs[0]["ID"]["Span"], "0000000000000002");
        assert!(subs[0]["Sub"].is_null());
    }

    #[test]
    fn test_split_json_chunks() {
        assert_eq!(split_json_chunks(b"", 4096), vec![Vec::<u8>::new()]);
        assert_eq!(split_json_chunks(&vec![b'a'; 4096], 4096).len(), 1);
        let chunks = split_json_chunks(&vec![b'b'; 4097], 4096);
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0].len(), 4096);
        assert_eq!(chunks[1].len(), 1);
    }

    #[test]
    fn test_build_row_tree_indentation_sort_and_truncation() {
        // Fractional .123456999 must truncate to .123456 (NOT round to .123457)
        let t0 = unix_sys_time(1_700_000_000, 123_456_999);
        let t_late = unix_sys_time(1_700_000_000, 200_000_000);
        let t_early = unix_sys_time(1_700_000_000, 150_000_000);
        let t_grand = unix_sys_time(1_700_000_000, 160_000_000);

        let spans = vec![
            RawSpan {
                trace_id: 1,
                span_id: 1,
                parent_span_id: 0,
                operation: "trace".to_owned(),
                start: t0,
                duration: 1_500_000,
                tags: BTreeMap::new(),
                logs: Vec::new(),
            },
            // Intentionally insert later child before earlier child
            RawSpan {
                trace_id: 1,
                span_id: 2,
                parent_span_id: 1,
                operation: "second".to_owned(),
                start: t_late,
                duration: 250_000,
                tags: BTreeMap::new(),
                logs: Vec::new(),
            },
            RawSpan {
                trace_id: 1,
                span_id: 3,
                parent_span_id: 1,
                operation: "first".to_owned(),
                start: t_early,
                duration: 500_000,
                tags: BTreeMap::new(),
                logs: Vec::new(),
            },
            RawSpan {
                trace_id: 1,
                span_id: 4,
                parent_span_id: 3,
                operation: "grandchild".to_owned(),
                start: t_grand,
                duration: 100_000,
                tags: BTreeMap::new(),
                logs: Vec::new(),
            },
        ];

        let rows = build_row_tree(&spans);
        let ops: Vec<&str> = rows.iter().map(|r| r.operation.as_str()).collect();
        assert_eq!(
            ops,
            vec!["trace", "  ├─first", "  │ └─grandchild", "  └─second"]
        );
        assert!(
            rows[0].start_ts.ends_with(".123456"),
            "got {}",
            rows[0].start_ts
        );
        assert_eq!(rows[0].duration, "1.5ms");
        assert_eq!(rows[1].duration, "500µs");
    }

    #[test]
    fn test_build_log_rows_and_from_go_time_rounding() {
        let t_round_up = unix_sys_time(1_700_000_000, 123_456_500);
        let t_round_down = unix_sys_time(1_700_000_000, 123_456_499);
        let t_carry = unix_sys_time(1_700_000_000, 999_999_500);
        assert_eq!(
            round_go_time_micros(&from_system_time(t_round_up)).nanosecond(),
            123_457_000
        );
        assert_eq!(
            round_go_time_micros(&from_system_time(t_round_down)).nanosecond(),
            123_456_000
        );
        assert_eq!(
            round_go_time_micros(&from_system_time(t_carry)).nanosecond(),
            0
        );
        assert_eq!(
            round_go_time_micros(&from_system_time(t_carry)).unix(),
            1_700_000_001
        );

        let spans = vec![RawSpan {
            trace_id: 1,
            span_id: 1,
            parent_span_id: 0,
            operation: "session.runStmt".to_owned(),
            start: t_round_down,
            duration: 1_000,
            tags: BTreeMap::from([
                ("b".to_owned(), "2".to_owned()),
                ("a".to_owned(), "1".to_owned()),
            ]),
            logs: vec![
                SpanLog {
                    timestamp: t_round_up,
                    fields: vec![LogField::new("sql", "SELECT 1")],
                },
                SpanLog {
                    timestamp: t_round_up,
                    fields: vec![LogField::new("event", "execute done")],
                },
            ],
        }];

        let rows = build_log_rows(&spans);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].event, "--- start span session.runStmt ----");
        assert_eq!(rows[0].tags, "");
        assert_eq!(rows[0].span_name, "session.runStmt");
        assert_eq!(rows[1].event, "execute done");
        assert_eq!(rows[1].tags, "map[a:1 b:2]");
        assert_eq!(rows[1].span_name, "session.runStmt");
    }

    #[test]
    fn test_tikv_exec_details_v2_read_deprecated_and_write_spans() {
        let t0 = unix_sys_time(1_700_000_000, 0);

        // 1. Read path with TimeDetailV2 + ScanDetailV2
        let rec_read = SpanRecorder::with_trace_id(10);
        let root_read = rec_read.start_root_at("rpcClient.SendRequest", t0);
        let end_read = record_tikv_spans_from_exec_details_v2(
            &root_read,
            t0,
            &TikvExecDetailsV2 {
                time_detail_v2: Some(TikvTimeDetailV2 {
                    total_rpc_wall_time_ns: 1_000_000,
                    wait_wall_time_ns: 200_000,
                    process_wall_time_ns: 500_000,
                    process_suspend_wall_time_ns: 50_000,
                }),
                time_detail: None,
                scan_detail_v2: Some(TikvScanDetailV2 {
                    get_snapshot_nanos: 100_000,
                    rocksdb_block_read_nanos: 300_000,
                }),
                write_detail: None,
            },
        );
        assert_eq!(end_read, unix_sys_time(1_700_000_000, 1_000_000));
        root_read.finish_at(end_read);
        let rows_read = build_row_tree(&rec_read.take_spans());
        let ops_read: Vec<&str> = rows_read.iter().map(|r| r.operation.as_str()).collect();
        assert_eq!(
            ops_read,
            vec![
                "rpcClient.SendRequest",
                "  └─tikv.RPC",
                "    ├─tikv.Wait",
                "    │ └─tikv.GetSnapshot",
                "    ├─tikv.Process",
                "    │ └─tikv.RocksDBBlockRead",
                "    └─tikv.Suspend",
            ]
        );

        // 2. Deprecated TimeDetail fallback: ms->ns conversion and NO tikv.Suspend
        let rec_old = SpanRecorder::with_trace_id(11);
        let root_old = rec_old.start_root_at("rpc", t0);
        let end_old = record_tikv_spans_from_exec_details_v2(
            &root_old,
            t0,
            &TikvExecDetailsV2 {
                time_detail_v2: None,
                time_detail: Some(TikvTimeDetailOld {
                    total_rpc_wall_time_ns: 5_000_000,
                    wait_wall_time_ms: 1,
                    process_wall_time_ms: 2,
                }),
                scan_detail_v2: None,
                write_detail: None,
            },
        );
        root_old.finish_at(end_old);
        let spans_old = rec_old.take_spans();
        assert!(!spans_old.iter().any(|s| s.operation == "tikv.Suspend"));
        let wait_span = spans_old
            .iter()
            .find(|s| s.operation == "tikv.Wait")
            .unwrap();
        assert_eq!(wait_span.duration, 1_000_000);
        let proc_span = spans_old
            .iter()
            .find(|s| s.operation == "tikv.Process")
            .unwrap();
        assert_eq!(proc_span.duration, 2_000_000);

        // 3. WriteDetail: async PersistLog tag + cursor not advanced + AsyncWrite calcDur excludes async
        //    + RocksDBBlockRead suppressed when write_detail is present + zero dur skipped
        let rec_w = SpanRecorder::with_trace_id(12);
        let root_w = rec_w.start_root_at("rpc", t0);
        let end_w = record_tikv_spans_from_exec_details_v2(
            &root_w,
            t0,
            &TikvExecDetailsV2 {
                time_detail_v2: Some(TikvTimeDetailV2 {
                    total_rpc_wall_time_ns: 2_000_000,
                    wait_wall_time_ns: 100_000,
                    process_wall_time_ns: 200_000,
                    process_suspend_wall_time_ns: 0,
                }),
                time_detail: None,
                scan_detail_v2: Some(TikvScanDetailV2 {
                    get_snapshot_nanos: 50_000,
                    rocksdb_block_read_nanos: 99_000, // suppressed because write_detail is Some
                }),
                write_detail: Some(TikvWriteDetail {
                    store_batch_wait_nanos: 10_000,
                    propose_send_wait_nanos: 20_000,
                    persist_log_nanos: 500_000,
                    raft_db_write_leader_wait_nanos: 100_000,
                    raft_db_sync_log_nanos: 200_000,
                    raft_db_write_memtable_nanos: 50_000,
                    commit_log_nanos: 300_000,
                    apply_batch_wait_nanos: 40_000,
                    apply_log_nanos: 150_000,
                    apply_mutex_lock_nanos: 10_000,
                    apply_write_leader_wait_nanos: 20_000,
                    apply_write_wal_nanos: 30_000,
                    apply_write_memtable_nanos: 40_000,
                }),
            },
        );
        root_w.finish_at(end_w);
        let spans_w = rec_w.take_spans();
        assert!(
            !spans_w
                .iter()
                .any(|s| s.operation == "tikv.RocksDBBlockRead")
        );
        assert!(!spans_w.iter().any(|s| s.operation == "tikv.Suspend"));

        let persist = spans_w
            .iter()
            .find(|s| s.operation == "tikv.PersistLog")
            .unwrap();
        let commit = spans_w
            .iter()
            .find(|s| s.operation == "tikv.CommitLog")
            .unwrap();
        let async_write = spans_w
            .iter()
            .find(|s| s.operation == "tikv.AsyncWrite")
            .unwrap();
        // Go client-go sets `"async": "true"` after FinishWithOptions, so the recorded span has no tags.
        assert!(persist.tags.is_empty());
        // PersistLog is async -> cursor did NOT advance, so CommitLog starts at the exact same timestamp
        assert_eq!(persist.start, commit.start);
        // AsyncWrite duration = 10_000 + 20_000 + 300_000 + 40_000 + 150_000 = 520_000 (excludes PersistLog)
        assert_eq!(async_write.duration, 520_000);
    }
}
