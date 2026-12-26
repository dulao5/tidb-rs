//! go-file: pkg/server/http_status.go
//!
//! HTTP `/debug/pprof/*` endpoints (`pkg/server/http_status.go:80-87,311-316`, block `D03.2` S4a).
//!
//! - `GET /debug/pprof/`: minimal HTML index (`200 OK`, `text/html; charset=utf-8`,
//!   `X-Content-Type-Options: nosniff`) listing supported profiles (`profile`, `heap`).
//! - `GET /debug/pprof/profile[?seconds=N]`: shared 1-second-round CPU sampler
//!   (`ParallelCpuProfiler`, mirroring Go `pkg/util/cpuprofile/cpuprofile.go:89-220`) backed by
//!   `pprof` (`prost-codec` + gzip); concurrent requests (continuous profiling + manual Dashboard)
//!   all succeed with `200 OK` (never `500`), and there is no non-Go `seconds > 300` cap.
//! - `GET /debug/pprof/heap[?gc=N][&debug=N]`: delegates to the binary's jemalloc heap profiler
//!   callback (`jemalloc_pprof` with `symbolize` feature), returning `501 Not Implemented` +
//!   `X-Go-Pprof: 1` when disabled at build time, disabled at runtime (`prof:false`), inactive at
//!   runtime (`prof_active:false`, never auto-activated), or requested with `?debug > 0`.
//! - 8 Go-runtime-only subpaths (`goroutine`, `block`, `mutex`, `threadcreate`, `allocs`, `trace`,
//!   `cmdline`, `symbol`): keep HTTP `404 Not Found` + `X-Go-Pprof: 1` + clear plain-text message
//!   per owner ruling `R11`.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use super::HttpStatusContext;
use super::util::{
    CONTENT_TYPE_HTML, CONTENT_TYPE_TEXT, HttpRequest, HttpResponse, form_get, parse_form_values,
};

/// Default CPU profile duration in seconds when `seconds` is omitted, invalid, or `<= 0`
/// (Go `pkg/util/cpuprofile/pprof_api.go:38-40`).
pub const DEFAULT_CPU_PROFILE_SECONDS: u64 = 30;

/// Binary pprof `Content-Type` header (`pkg/util/cpuprofile/pprof_api.go:49`).
pub const CONTENT_TYPE_OCTET_STREAM: &str = "application/octet-stream";

/// All 8 Go-runtime-only `/debug/pprof/*` subpaths that remain HTTP `404 Not Found` under
/// owner ruling `R11` (`pprof-goroutine-mutex-unsupported`, `specs/D03.2-http-status/spec.md` §5.3).
pub const GO_ONLY_PPROF_SUBPATHS: &[&str] = &[
    "goroutine",
    "block",
    "mutex",
    "threadcreate",
    "allocs",
    "trace",
    "cmdline",
    "symbol",
];

/// Outcome of a `/debug/pprof/heap` capture attempt from the binary's allocator layer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HeapProfileOutcome {
    /// Gzipped protobuf pprof payload ready to serve (`200 OK`).
    Ok(Vec<u8>),
    /// Binary built without `heap-prof` feature or on an unsupported platform (`501`).
    NotEnabledInBuild,
    /// Binary built with `heap-prof`, but disabled at runtime (`_RJEM_MALLOC_CONF=prof:false`,
    /// `PROF_CTL` is `None`) (`501`).
    DisabledAtRuntime,
    /// Binary built with `heap-prof`, `opt.prof=true`, but `prof_active=false` (`501`).
    InactiveAtRuntime,
    /// Unexpected internal error while dumping/encoding the active heap profile (`500`).
    Error(String),
}

/// Async callback wired by `tidb-server-bin` to dump a symbolized jemalloc heap pprof.
pub type HeapProfilerFn =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = HeapProfileOutcome> + Send>> + Send + Sync>;

/// Go `serveError` (`pkg/server/http_status.go:80-87`): sets `Content-Type: text/plain; charset=utf-8`,
/// `X-Content-Type-Options: nosniff`, `X-Go-Pprof: 1`, omits `Content-Disposition`, and writes `txt + "\n"`.
// go: serveError L1
pub fn serve_error(status: u16, txt: &str) -> HttpResponse {
    let mut resp = HttpResponse::with_text(status, CONTENT_TYPE_TEXT, format!("{txt}\n"));
    resp.set_header("X-Content-Type-Options", "nosniff");
    resp.set_header("X-Go-Pprof", "1");
    resp
}

/// Dispatches all `/debug/pprof/*` routes (`pkg/server/http_status.go:311-316`).
// glue: /debug/pprof/* route dispatcher
pub async fn handle_pprof(
    subpath: &str,
    req: &HttpRequest<'_>,
    ctx: &HttpStatusContext,
) -> HttpResponse {
    match subpath {
        "" => handle_pprof_index(),
        "profile" => handle_cpu_profile(req).await,
        "heap" => handle_heap_profile(req, ctx).await,
        name if GO_ONLY_PPROF_SUBPATHS.contains(&name) => serve_error(
            404,
            &format!("{name} profile is not supported on tidb-rs (Go runtime only)"),
        ),
        _ => serve_error(404, "Unknown profile"),
    }
}

/// Serves `GET /debug/pprof/` (`200 OK`, `text/html; charset=utf-8`, `X-Content-Type-Options: nosniff`).
fn handle_pprof_index() -> HttpResponse {
    const HTML: &str = "<html>\n<head>\n<title>/debug/pprof/</title>\n</head>\n<body>\n/debug/pprof/<br>\n<br>\nTypes of profiles available on tidb-rs:<br>\n<table>\n<tr><td><a href='profile'>profile</a></td><td>CPU profile (pprof protobuf, ?seconds=N, default 30)</td></tr>\n<tr><td><a href='heap'>heap</a></td><td>jemalloc heap profile (pprof protobuf)</td></tr>\n</table>\n<p>Go runtime-only profiles (goroutine, block, mutex, threadcreate, allocs, trace, cmdline, symbol) are not supported on tidb-rs (HTTP 404, ruling R11).</p>\n</body>\n</html>\n";
    let mut resp = HttpResponse::with_text(200, CONTENT_TYPE_HTML, HTML);
    resp.set_header("X-Content-Type-Options", "nosniff");
    resp
}

/// Parses `?seconds=N` matching Go `pkg/util/cpuprofile/pprof_api.go:37-40` (no upper cap).
pub fn parse_cpu_profile_seconds(req: &HttpRequest<'_>) -> u64 {
    let params = parse_form_values(req.query, req.content_type, req.body);
    let raw = form_get(&params, "seconds");
    match raw.parse::<i64>() {
        Ok(sec) if sec > 0 => sec as u64,
        _ => DEFAULT_CPU_PROFILE_SECONDS,
    }
}

/// Parses `?debug=N` for `/debug/pprof/heap` (returns `true` if `debug` parses as an integer `> 0`).
pub fn is_heap_text_debug_requested(req: &HttpRequest<'_>) -> bool {
    let params = parse_form_values(req.query, req.content_type, req.body);
    let raw = form_get(&params, "debug");
    matches!(raw.parse::<i64>(), Ok(v) if v > 0)
}

async fn handle_heap_profile(req: &HttpRequest<'_>, ctx: &HttpStatusContext) -> HttpResponse {
    if is_heap_text_debug_requested(req) {
        return serve_error(
            501,
            "text-format heap debug dump (debug>0) is not supported on tidb-rs",
        );
    }
    // `?gc=<n>` is silently ignored (no Go GC in tidb-rs).
    let Some(profiler) = ctx.heap_profiler.as_ref() else {
        return serve_error(501, "heap profiling is not enabled in this build");
    };
    match profiler().await {
        HeapProfileOutcome::Ok(gzipped_pprof) => {
            let mut resp = HttpResponse::with_bytes(200, CONTENT_TYPE_OCTET_STREAM, gzipped_pprof);
            resp.set_header("X-Content-Type-Options", "nosniff");
            resp.set_header("Content-Disposition", "attachment; filename=\"heap\"");
            resp
        }
        HeapProfileOutcome::NotEnabledInBuild => {
            serve_error(501, "heap profiling is not enabled in this build")
        }
        HeapProfileOutcome::DisabledAtRuntime => {
            serve_error(501, "heap profiling is disabled at runtime (prof:false)")
        }
        HeapProfileOutcome::InactiveAtRuntime => {
            serve_error(501, "heap profiling is inactive (prof_active:false)")
        }
        HeapProfileOutcome::Error(err) => {
            serve_error(500, &format!("Could not dump heap profile: {err}"))
        }
    }
}

#[cfg(not(unix))]
async fn handle_cpu_profile(_req: &HttpRequest<'_>) -> HttpResponse {
    serve_error(501, "CPU profiling is not supported on this platform")
}

#[cfg(unix)]
async fn handle_cpu_profile(req: &HttpRequest<'_>) -> HttpResponse {
    let seconds = parse_cpu_profile_seconds(req);
    match unix_cpu::GLOBAL_CPU_PROFILER
        .collect_gzipped_pprof(seconds)
        .await
    {
        Ok(gzipped) => {
            let mut resp = HttpResponse::with_bytes(200, CONTENT_TYPE_OCTET_STREAM, gzipped);
            resp.set_header("X-Content-Type-Options", "nosniff");
            resp.set_header("Content-Disposition", "attachment; filename=\"profile\"");
            resp
        }
        Err(err) => serve_error(500, &format!("Could not enable CPU profiling: {err}")),
    }
}

/// Registers `GLOBAL_CPU_PROFILER` as the process-global local CPU profiler callback for
/// `PERFORMANCE_SCHEMA.tidb_profile_cpu` (`D06.6` S2, N0 inversion).
// glue: registers tidb-server shared CPU sampler into tidb-executor::profile
pub fn register_local_cpu_profiler() {
    #[cfg(unix)]
    {
        tidb_executor::profile::register_local_cpu_profiler(std::sync::Arc::new(|seconds| {
            Box::pin(async move {
                unix_cpu::GLOBAL_CPU_PROFILER
                    .collect_gzipped_pprof(seconds)
                    .await
                    .map_err(|e| {
                        tidb_base::errors::new(format!("Could not enable CPU profiling: {e}"))
                    })
            })
        }));
    }
    #[cfg(not(unix))]
    {
        tidb_executor::profile::register_local_cpu_profiler(std::sync::Arc::new(|_| {
            Box::pin(async {
                Err(tidb_base::errors::new(
                    "CPU profiling is not supported on this platform",
                ))
            })
        }));
    }
}

/// Clears `backtrace-rs`'s global DWARF symbolization cache if the shared CPU profiler is not
/// currently running, so one-shot `/debug/pprof/heap` dumps do not pin ~270 MB of DWARF state
/// in memory indefinitely.
#[cfg(unix)]
pub fn clear_symbol_cache_if_cpu_idle() {
    if !unix_cpu::GLOBAL_CPU_PROFILER.is_running() {
        tidb_cpu_profiler::clear_symbol_cache();
    }
}

#[cfg(not(unix))]
pub fn clear_symbol_cache_if_cpu_idle() {}

/// Strips jemalloc and Rust global-allocator prefix frames from a gzipped heap pprof payload so
/// `go tool pprof -top` attributes flat/self space to the allocating callers (matching Go's
/// `runtime.mallocgc` frame trimming).
#[cfg(unix)]
pub fn strip_heap_allocator_frames(gzipped_pprof: &[u8]) -> Result<Vec<u8>, String> {
    unix_cpu::strip_heap_allocator_frames_gzipped(gzipped_pprof)
}

#[cfg(not(unix))]
pub fn strip_heap_allocator_frames(gzipped_pprof: &[u8]) -> Result<Vec<u8>, String> {
    Ok(gzipped_pprof.to_vec())
}

#[cfg(unix)]
mod unix_cpu {
    use std::collections::HashMap;
    use std::io::{Read as _, Write as _};
    use std::sync::{Arc, Condvar, LazyLock, Mutex};
    use std::time::{Duration, Instant, SystemTime};

    use flate2::Compression;
    use flate2::read::GzDecoder;
    use flate2::write::GzEncoder;
    use pprof::protos;
    use pprof::protos::Message as _;
    use tidb_cpu_profiler::{CpuSamplerSession, RawStackKey, ResolvedFrame};
    use tokio::sync::{Notify, mpsc};

    const CPU_SAMPLE_FREQUENCY_HZ: i32 = 100;
    // Shared-object name substrings skipped in the SIGPROF handler before unwinding
    // (jemalloc is statically linked, while libgcc / libc / macOS libunwind & libsystem guard
    // against unwinding inside unwinder or allocator/loader locks).
    const CPU_SAMPLE_BLOCKLIST: &[&str] = &[
        "libc",
        "libgcc",
        "pthread",
        "vdso",
        "libunwind",
        "libsystem_c",
        "libsystem_malloc",
        "dyld",
    ];
    const ROUND_DURATION: Duration = Duration::from_secs(1);
    // Drain the 1 MiB double-buffer every 100 ms (matching Go `runtime/pprof/pprof.go:863`
    // `profileWriter`) so the fixed 1 MiB buffer sustains ~8k samples/s (~80 busy cores at 100 Hz)
    // while still emitting one merged profile round per second.
    const DRAIN_INTERVAL: Duration = Duration::from_millis(100);
    // Synthetic function name for dropped samples, matching Go `runtime/pprof/pprof.go:332`.
    const LOST_PROFILE_EVENT_FN: &str = "runtime/pprof.lostProfileEvent";

    struct RoundData {
        profile: protos::Profile,
        dropped_buffer_full: u64,
        dropped_unwind_busy: u64,
    }

    type RoundMessage = Result<Arc<RoundData>, String>;

    struct ProfilerState {
        next_id: u64,
        consumers: HashMap<u64, mpsc::Sender<RoundMessage>>,
        running: bool,
        generation: u64,
    }

    struct ProfilerShared {
        state: Mutex<ProfilerState>,
        cvar: Condvar,
        stopped_notify: Notify,
    }

    /// Shared single-sampler, multi-consumer CPU profiler mirroring Go's `parallelCPUProfiler`
    /// (`pkg/util/cpuprofile/cpuprofile.go:89-220`).
    ///
    /// While one or more HTTP consumers are registered, a single background OS thread runs 1-second
    /// `pprof` sampling rounds at 100 Hz, converts each round into a `Send + Sync`
    /// `pprof::protos::Profile`, and fans it out to every consumer. Each consumer folds rounds
    /// incrementally into a [`ProfileAccumulator`] so memory is bounded by distinct stacks rather
    /// than profile duration. When the last consumer unregisters (including via `Drop` on client
    /// disconnect), the sampler stops cleanly and releases `backtrace-rs`'s global DWARF symbol
    /// cache.
    pub(super) struct ParallelCpuProfiler {
        shared: Arc<ProfilerShared>,
    }

    pub(super) static GLOBAL_CPU_PROFILER: LazyLock<ParallelCpuProfiler> =
        LazyLock::new(ParallelCpuProfiler::new);

    struct CpuProfileSubscription {
        id: u64,
        shared: Arc<ProfilerShared>,
        rx: mpsc::Receiver<RoundMessage>,
    }

    impl Drop for CpuProfileSubscription {
        fn drop(&mut self) {
            if let Ok(mut guard) = self.shared.state.lock() {
                guard.consumers.remove(&self.id);
                if guard.consumers.is_empty() {
                    self.shared.cvar.notify_all();
                }
            }
        }
    }

    impl ParallelCpuProfiler {
        fn new() -> Self {
            Self {
                shared: Arc::new(ProfilerShared {
                    state: Mutex::new(ProfilerState {
                        next_id: 1,
                        consumers: HashMap::new(),
                        running: false,
                        generation: 0,
                    }),
                    cvar: Condvar::new(),
                    stopped_notify: Notify::new(),
                }),
            }
        }

        fn subscribe(&self) -> Result<CpuProfileSubscription, String> {
            let (tx, rx) = mpsc::channel(4);
            let mut guard = self
                .shared
                .state
                .lock()
                .map_err(|_| "cpu profiler state poisoned".to_owned())?;
            let id = guard.next_id;
            guard.next_id = guard.next_id.wrapping_add(1);
            guard.consumers.insert(id, tx);

            if !guard.running {
                guard.running = true;
                guard.generation = guard.generation.wrapping_add(1);
                let generation = guard.generation;
                let shared = Arc::clone(&self.shared);
                if let Err(err) = std::thread::Builder::new()
                    .name("cpu-profiler".to_owned())
                    .spawn(move || sampler_loop(shared, generation))
                {
                    guard.running = false;
                    guard.consumers.remove(&id);
                    return Err(format!("spawn cpu profiler thread failed: {err}"));
                }
            }

            Ok(CpuProfileSubscription {
                id,
                shared: Arc::clone(&self.shared),
                rx,
            })
        }

        pub(super) async fn collect_gzipped_pprof(&self, seconds: u64) -> Result<Vec<u8>, String> {
            let rounds_needed = seconds.max(1);
            let mut sub = self.subscribe()?;
            let mut acc = ProfileAccumulator::new();
            let mut total_dropped_full = 0u64;
            let mut total_dropped_busy = 0u64;

            for _ in 0..rounds_needed {
                let Some(round_res) = sub.rx.recv().await else {
                    return Err("cpu profiler stopped unexpectedly".to_owned());
                };
                let round = round_res?;
                total_dropped_full = total_dropped_full.saturating_add(round.dropped_buffer_full);
                total_dropped_busy = total_dropped_busy.saturating_add(round.dropped_unwind_busy);
                acc.merge_round(&round.profile);
                drop(round);
            }

            // Unregister immediately before finalizing/gzipping so the sampler can stop and clear
            // the DWARF symbol cache if we were the last active consumer.
            drop(sub);

            let total_dropped = total_dropped_full.saturating_add(total_dropped_busy);
            if total_dropped > 0 {
                tidb_base::log_warn!(
                    "cpu profile dropped samples (emitted as runtime/pprof.lostProfileEvent)",
                    "seconds" => seconds,
                    "dropped_buffer_full" => total_dropped_full,
                    "dropped_unwind_busy" => total_dropped_busy,
                    "total_dropped" => total_dropped,
                );
            }

            tokio::task::spawn_blocking(move || {
                let merged = acc.into_profile()?;
                encode_profile_gzipped(&merged)
            })
            .await
            .map_err(|e| format!("cpu profile encode task failed: {e}"))?
        }

        pub(super) fn is_running(&self) -> bool {
            self.shared.state.lock().map(|g| g.running).unwrap_or(false)
        }

        #[cfg(test)]
        pub(super) fn generation(&self) -> u64 {
            self.shared.state.lock().map(|g| g.generation).unwrap_or(0)
        }

        #[cfg(test)]
        pub(super) async fn wait_until_stopped(&self, timeout: Duration) -> bool {
            let deadline = tokio::time::Instant::now() + timeout;
            loop {
                let notified = self.shared.stopped_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if !self.is_running() {
                    return true;
                }
                if tokio::time::timeout_at(deadline, notified).await.is_err() {
                    return !self.is_running();
                }
            }
        }
    }

    struct SamplerExitGuard {
        session: Option<CpuSamplerSession>,
        shared: Arc<ProfilerShared>,
        generation: u64,
    }

    impl Drop for SamplerExitGuard {
        fn drop(&mut self) {
            // Stop ITIMER_PROF, restore SIG_IGN, wait for in-flight signals, free the 1 MiB
            // sample buffer, and release the global session lock BEFORE marking stopped.
            drop(self.session.take());
            tidb_cpu_profiler::clear_symbol_cache();
            if let Ok(mut guard) = self.shared.state.lock()
                && guard.generation == self.generation
            {
                guard.running = false;
            }
            self.shared.stopped_notify.notify_waiters();
        }
    }

    pub(super) fn build_round_profile(
        raw_samples: &HashMap<RawStackKey, u64>,
        sym_cache: &mut HashMap<usize, ResolvedFrame>,
        frequency_hz: i32,
        round_start_wall: SystemTime,
        round_duration: Duration,
        dropped_samples: u64,
    ) -> protos::Profile {
        let mut string_table = vec![String::new()];
        let mut string_map: HashMap<String, i64> = HashMap::new();
        string_map.insert(String::new(), 0);
        let mut intern = |s: &str| -> i64 {
            if let Some(&idx) = string_map.get(s) {
                return idx;
            }
            let idx = string_table.len() as i64;
            string_table.push(s.to_owned());
            string_map.insert(s.to_owned(), idx);
            idx
        };

        let samples_str = intern("samples");
        let count_str = intern("count");
        let cpu_str = intern("cpu");
        let nanos_str = intern("nanoseconds");
        let thread_str = intern("thread");

        let period = 1_000_000_000i64 / i64::from(frequency_hz.max(1));

        let mut fn_table: Vec<protos::Function> = Vec::new();
        let mut fn_map: HashMap<(i64, i64, i64), u64> = HashMap::new();
        let mut loc_table: Vec<protos::Location> = Vec::new();
        let mut loc_map: HashMap<usize, u64> = HashMap::new();
        let mut samples: Vec<protos::Sample> = Vec::with_capacity(raw_samples.len());

        for (key, &count) in raw_samples {
            if count == 0 {
                continue;
            }
            // Populate per-session IP symbolization cache and locate the signal-handler frame
            // so we strip the handler and its adjacent kernel signal trampoline cleanly.
            let mut skip_prefix = 0usize;
            for (idx, &ip) in key.ips.iter().enumerate() {
                let resolved = sym_cache
                    .entry(ip)
                    .or_insert_with(|| tidb_cpu_profiler::resolve_ip(ip));
                if resolved.is_signal_handler {
                    skip_prefix = idx + 2;
                }
            }

            let mut locs = Vec::with_capacity(key.ips.len().saturating_sub(skip_prefix));
            for &ip in key.ips.iter().skip(skip_prefix) {
                if let Some(&loc_id) = loc_map.get(&ip) {
                    if loc_id != 0 {
                        locs.push(loc_id);
                    }
                    continue;
                }
                let resolved = &sym_cache[&ip];
                if resolved.symbols.is_empty() {
                    loc_map.insert(ip, 0);
                    continue;
                }
                let mut lines = Vec::with_capacity(resolved.symbols.len());
                for sym in &resolved.symbols {
                    let name_idx = intern(&sym.name);
                    let sys_idx = intern(&sym.system_name);
                    let file_idx = intern(&sym.filename);
                    let fn_id = *fn_map
                        .entry((name_idx, sys_idx, file_idx))
                        .or_insert_with(|| {
                            let id = fn_table.len() as u64 + 1;
                            fn_table.push(protos::Function {
                                id,
                                name: name_idx,
                                system_name: sys_idx,
                                filename: file_idx,
                                start_line: 0,
                            });
                            id
                        });
                    lines.push(protos::Line {
                        function_id: fn_id,
                        line: i64::from(sym.lineno),
                    });
                }
                let loc_id = loc_table.len() as u64 + 1;
                loc_table.push(protos::Location {
                    id: loc_id,
                    mapping_id: 0,
                    address: ip as u64,
                    line: lines,
                    is_folded: false,
                });
                loc_map.insert(ip, loc_id);
                locs.push(loc_id);
            }

            if locs.is_empty() {
                continue;
            }

            let thread_label = intern(&key.thread_name_or_id());
            let count_i64 = count as i64;
            samples.push(protos::Sample {
                location_id: locs,
                value: vec![count_i64, count_i64.saturating_mul(period)],
                label: vec![protos::Label {
                    key: thread_str,
                    str: thread_label,
                    num: 0,
                    num_unit: 0,
                }],
            });
        }

        if dropped_samples > 0 {
            let lost_name = intern(LOST_PROFILE_EVENT_FN);
            let fn_id = *fn_map.entry((lost_name, lost_name, 0)).or_insert_with(|| {
                let id = fn_table.len() as u64 + 1;
                fn_table.push(protos::Function {
                    id,
                    name: lost_name,
                    system_name: lost_name,
                    filename: 0,
                    start_line: 0,
                });
                id
            });
            let loc_id = loc_table.len() as u64 + 1;
            loc_table.push(protos::Location {
                id: loc_id,
                mapping_id: 0,
                address: 0,
                line: vec![protos::Line {
                    function_id: fn_id,
                    line: 0,
                }],
                is_folded: false,
            });
            let dropped_i64 = dropped_samples.min(i64::MAX as u64) as i64;
            samples.push(protos::Sample {
                location_id: vec![loc_id],
                value: vec![dropped_i64, dropped_i64.saturating_mul(period)],
                label: Vec::new(),
            });
        }

        let samples_vt = protos::ValueType {
            ty: samples_str,
            unit: count_str,
        };
        let cpu_vt = protos::ValueType {
            ty: cpu_str,
            unit: nanos_str,
        };
        let time_nanos = round_start_wall
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
            .min(i64::MAX as u128) as i64;
        let duration_nanos = round_duration.as_nanos().min(i64::MAX as u128) as i64;

        protos::Profile {
            sample_type: vec![samples_vt, cpu_vt.clone()],
            sample: samples,
            mapping: Vec::new(),
            location: loc_table,
            function: fn_table,
            string_table,
            drop_frames: 0,
            keep_frames: 0,
            time_nanos,
            duration_nanos,
            period_type: Some(cpu_vt),
            period,
            comment: Vec::new(),
            default_sample_type: 0,
        }
    }

    fn sampler_loop(shared: Arc<ProfilerShared>, generation: u64) {
        // Release the 1 MiB sample buffer + backtrace-rs DWARF cache (~270 MB on release
        // binaries), clear `running` for this generation, and wake stop waiters on every exit.
        let mut exit_guard = SamplerExitGuard {
            session: None,
            shared: Arc::clone(&shared),
            generation,
        };

        loop {
            {
                let Ok(guard) = shared.state.lock() else {
                    return;
                };
                if guard.consumers.is_empty() {
                    return;
                }
            }

            // Start ONE continuous SIGPROF session with a single 1 MiB double-buffer and reuse
            // both the buffer and per-session symbol cache across all 1-second rounds.
            let session =
                match CpuSamplerSession::start(CPU_SAMPLE_FREQUENCY_HZ, CPU_SAMPLE_BLOCKLIST) {
                    Ok(s) => s,
                    Err(err) => {
                        let msg = err.to_string();
                        let Ok(guard) = shared.state.lock() else {
                            return;
                        };
                        for tx in guard.consumers.values() {
                            let _ = tx.try_send(Err(msg.clone()));
                        }
                        return;
                    }
                };
            // Keep DWARF symbolization work on this dedicated cpu-profiler thread out of
            // application CPU profiles.
            session.exclude_current_thread();
            exit_guard.session = Some(session);

            let mut raw_samples: HashMap<RawStackKey, u64> = HashMap::new();
            let mut sym_cache: HashMap<usize, ResolvedFrame> = HashMap::new();

            loop {
                tidb_metrics::cpu_profile_inc();
                let round_start_wall = SystemTime::now();
                let round_start = Instant::now();
                let round_deadline = round_start + ROUND_DURATION;
                raw_samples.clear();
                let mut round_dropped_full = 0u64;
                let mut round_dropped_busy = 0u64;
                let mut aborted_empty = false;

                loop {
                    let now = Instant::now();
                    if now >= round_deadline {
                        break;
                    }
                    let next_drain = (now + DRAIN_INTERVAL).min(round_deadline);
                    {
                        let Ok(mut guard) = shared.state.lock() else {
                            return;
                        };
                        loop {
                            if guard.consumers.is_empty() {
                                aborted_empty = true;
                                break;
                            }
                            let Some(rem) = next_drain.checked_duration_since(Instant::now())
                            else {
                                break;
                            };
                            if rem.is_zero() {
                                break;
                            }
                            #[expect(
                                clippy::disallowed_methods,
                                reason = "dedicated OS cpu-profiler thread, off tokio runtime"
                            )]
                            let Ok((g, wait_res)) = shared.cvar.wait_timeout(guard, rem) else {
                                return;
                            };
                            guard = g;
                            if wait_res.timed_out() {
                                break;
                            }
                        }
                    }

                    if aborted_empty {
                        break;
                    }

                    let Some(session_ref) = exit_guard.session.as_mut() else {
                        return;
                    };
                    let stats = session_ref.drain_into(&mut raw_samples);
                    round_dropped_full =
                        round_dropped_full.saturating_add(stats.dropped_buffer_full);
                    round_dropped_busy =
                        round_dropped_busy.saturating_add(stats.dropped_unwind_busy);
                }

                if aborted_empty {
                    break;
                }

                let round_duration = round_start.elapsed();
                let Some(session_ref) = exit_guard.session.as_mut() else {
                    return;
                };
                let freq = session_ref.frequency_hz();
                let total_dropped = round_dropped_full.saturating_add(round_dropped_busy);
                let profile = build_round_profile(
                    &raw_samples,
                    &mut sym_cache,
                    freq,
                    round_start_wall,
                    round_duration,
                    total_dropped,
                );
                let msg: RoundMessage = Ok(Arc::new(RoundData {
                    profile,
                    dropped_buffer_full: round_dropped_full,
                    dropped_unwind_busy: round_dropped_busy,
                }));

                let Ok(mut guard) = shared.state.lock() else {
                    return;
                };
                guard
                    .consumers
                    .retain(|_, tx| match tx.try_send(msg.clone()) {
                        Ok(()) | Err(mpsc::error::TrySendError::Full(_)) => true,
                        Err(mpsc::error::TrySendError::Closed(_)) => false,
                    });
                if guard.consumers.is_empty() {
                    break;
                }
            }

            // Drop the active session and symbol caches BEFORE checking whether a new consumer
            // arrived during shutdown; this ensures zero idle RSS retention and zero `AlreadyRunning`
            // race with the next sampler generation.
            drop(exit_guard.session.take());
            drop(sym_cache);
            drop(raw_samples);
            tidb_cpu_profiler::clear_symbol_cache();

            let Ok(mut guard) = shared.state.lock() else {
                return;
            };
            if guard.consumers.is_empty() {
                if guard.generation == generation {
                    guard.running = false;
                }
                return;
            }
        }
    }

    fn str_at(table: &[String], idx: i64) -> &str {
        usize::try_from(idx)
            .ok()
            .and_then(|i| table.get(i))
            .map(String::as_str)
            .unwrap_or("")
    }

    type SampleKey = (Vec<u64>, Vec<(i64, i64, i64, i64)>);

    /// Incremental `pprof::protos::Profile` accumulator that folds each 1-second sampling round as
    /// it arrives (matching Go `cpuprofile.Collector`), keeping memory O(distinct stacks) rather
    /// than O(seconds).
    pub(super) struct ProfileAccumulator {
        string_table: Vec<String>,
        string_map: HashMap<String, i64>,
        sample_type: Vec<protos::ValueType>,
        period_type: Option<protos::ValueType>,
        period: i64,
        time_nanos: i64,
        default_sample_type: i64,
        total_duration_nanos: i64,
        fn_table: Vec<protos::Function>,
        fn_map: HashMap<(i64, i64, i64, i64), u64>,
        loc_table: Vec<protos::Location>,
        loc_map: HashMap<Vec<(u64, i64)>, u64>,
        sample_idx: HashMap<SampleKey, usize>,
        samples: Vec<protos::Sample>,
        rounds_merged: usize,
    }

    impl ProfileAccumulator {
        pub(super) fn new() -> Self {
            let mut string_map = HashMap::new();
            string_map.insert(String::new(), 0);
            Self {
                string_table: vec![String::new()],
                string_map,
                sample_type: Vec::new(),
                period_type: None,
                period: 0,
                time_nanos: 0,
                default_sample_type: 0,
                total_duration_nanos: 0,
                fn_table: Vec::new(),
                fn_map: HashMap::new(),
                loc_table: Vec::new(),
                loc_map: HashMap::new(),
                sample_idx: HashMap::new(),
                samples: Vec::new(),
                rounds_merged: 0,
            }
        }

        fn intern(&mut self, s: &str) -> i64 {
            if let Some(&idx) = self.string_map.get(s) {
                return idx;
            }
            let idx = self.string_table.len() as i64;
            self.string_table.push(s.to_owned());
            self.string_map.insert(s.to_owned(), idx);
            idx
        }

        pub(super) fn merge_round(&mut self, round: &protos::Profile) {
            if self.rounds_merged == 0 {
                self.sample_type = round
                    .sample_type
                    .iter()
                    .map(|vt| protos::ValueType {
                        ty: self.intern(str_at(&round.string_table, vt.ty)),
                        unit: self.intern(str_at(&round.string_table, vt.unit)),
                    })
                    .collect();
                self.period_type = round.period_type.as_ref().map(|pt| protos::ValueType {
                    ty: self.intern(str_at(&round.string_table, pt.ty)),
                    unit: self.intern(str_at(&round.string_table, pt.unit)),
                });
                self.period = round.period;
                self.time_nanos = round.time_nanos;
                self.default_sample_type = round.default_sample_type;
            }
            self.rounds_merged += 1;
            self.total_duration_nanos = self
                .total_duration_nanos
                .saturating_add(round.duration_nanos);

            let mut old_fn_to_new: HashMap<u64, u64> = HashMap::with_capacity(round.function.len());
            for f in &round.function {
                let name = self.intern(str_at(&round.string_table, f.name));
                let system_name = self.intern(str_at(&round.string_table, f.system_name));
                let filename = self.intern(str_at(&round.string_table, f.filename));
                let key = (name, system_name, filename, f.start_line);
                let new_id = *self.fn_map.entry(key).or_insert_with(|| {
                    let id = self.fn_table.len() as u64 + 1;
                    self.fn_table.push(protos::Function {
                        id,
                        name,
                        system_name,
                        filename,
                        start_line: f.start_line,
                    });
                    id
                });
                old_fn_to_new.insert(f.id, new_id);
            }

            let mut old_loc_to_new: HashMap<u64, u64> =
                HashMap::with_capacity(round.location.len());
            for l in &round.location {
                let lines_key: Vec<(u64, i64)> = l
                    .line
                    .iter()
                    .map(|ln| {
                        let fid = old_fn_to_new.get(&ln.function_id).copied().unwrap_or(0);
                        (fid, ln.line)
                    })
                    .collect();
                let new_id = *self.loc_map.entry(lines_key.clone()).or_insert_with(|| {
                    let id = self.loc_table.len() as u64 + 1;
                    self.loc_table.push(protos::Location {
                        id,
                        mapping_id: 0,
                        address: l.address,
                        line: lines_key
                            .into_iter()
                            .map(|(function_id, line)| protos::Line { function_id, line })
                            .collect(),
                        is_folded: l.is_folded,
                    });
                    id
                });
                old_loc_to_new.insert(l.id, new_id);
            }

            for s in &round.sample {
                let loc_ids: Vec<u64> = s
                    .location_id
                    .iter()
                    .filter_map(|id| old_loc_to_new.get(id).copied())
                    .collect();
                let mut labels: Vec<protos::Label> = Vec::with_capacity(s.label.len());
                let mut label_key: Vec<(i64, i64, i64, i64)> = Vec::with_capacity(s.label.len());
                for lb in &s.label {
                    let k = self.intern(str_at(&round.string_table, lb.key));
                    let st = self.intern(str_at(&round.string_table, lb.str));
                    let nu = self.intern(str_at(&round.string_table, lb.num_unit));
                    labels.push(protos::Label {
                        key: k,
                        str: st,
                        num: lb.num,
                        num_unit: nu,
                    });
                    label_key.push((k, st, lb.num, nu));
                }
                let skey = (loc_ids.clone(), label_key);
                if let Some(&idx) = self.sample_idx.get(&skey) {
                    let existing = &mut self.samples[idx];
                    for (dst, src) in existing.value.iter_mut().zip(s.value.iter()) {
                        *dst = dst.saturating_add(*src);
                    }
                } else {
                    let idx = self.samples.len();
                    self.sample_idx.insert(skey, idx);
                    self.samples.push(protos::Sample {
                        location_id: loc_ids,
                        value: s.value.clone(),
                        label: labels,
                    });
                }
            }
        }

        pub(super) fn into_profile(self) -> Result<protos::Profile, String> {
            if self.rounds_merged == 0 {
                return Err("no cpu profile rounds collected".to_owned());
            }
            Ok(protos::Profile {
                sample_type: self.sample_type,
                sample: self.samples,
                mapping: Vec::new(),
                location: self.loc_table,
                function: self.fn_table,
                string_table: self.string_table,
                drop_frames: 0,
                keep_frames: 0,
                time_nanos: self.time_nanos,
                duration_nanos: self.total_duration_nanos,
                period_type: self.period_type,
                period: self.period,
                comment: Vec::new(),
                default_sample_type: self.default_sample_type,
            })
        }
    }

    #[cfg(test)]
    pub(super) fn merge_pprof_profiles(
        rounds: &[Arc<protos::Profile>],
    ) -> Result<protos::Profile, String> {
        let mut acc = ProfileAccumulator::new();
        for round in rounds {
            acc.merge_round(round);
        }
        acc.into_profile()
    }

    /// Returns `true` when `name` or `system_name` identifies an internal jemalloc or Rust global
    /// allocator frame at the leaf of a heap profile stack (analogous to Go trimming
    /// `runtime.mallocgc`).
    pub(super) fn is_heap_allocator_frame(name: &str, system_name: &str) -> bool {
        fn matches_one(s: &str) -> bool {
            if s.is_empty() {
                return false;
            }
            // jemalloc internal C symbols (prefixed or unprefixed) & libc malloc entrypoints
            if s.starts_with("_rjem_")
                || s.starts_with("je_")
                || s.starts_with("prof_backtrace")
                || s.starts_with("prof_alloc_")
                || s.starts_with("prof_tctx_")
                || s.starts_with("prof_malloc")
                || s.starts_with("prof_realloc")
                || s.starts_with("imalloc")
                || s.starts_with("icalloc")
                || s.starts_with("irealloc")
                || s.starts_with("irallocx")
                || s.starts_with("ialloc")
                || s.starts_with("do_rallocx")
                || s.starts_with("do_mallocx")
                || matches!(
                    s,
                    "malloc"
                        | "calloc"
                        | "realloc"
                        | "posix_memalign"
                        | "aligned_alloc"
                        | "memalign"
                        | "__libc_malloc"
                        | "__libc_calloc"
                        | "__libc_realloc"
                )
            {
                return true;
            }
            // Rust jemallocator, global allocator shims, and stdlib/hashbrown container allocation
            // plumbing (analogous to Go trimming `runtime.mallocgc`/`makeslice`/`growslice`/`newobject`
            // so `go tool pprof -top` attributes flat bytes to the allocating application callers).
            if s.contains("tikv_jemallocator::")
                || s.contains("tikv_jemalloc_sys::")
                || s.starts_with("__rust_alloc")
                || s.starts_with("__rust_realloc")
                || s.starts_with("__rdl_alloc")
                || s.starts_with("__rdl_realloc")
                || s.starts_with("__rg_alloc")
                || s.starts_with("__rg_realloc")
                || s.starts_with("__rustc::__rust_alloc")
                || s.starts_with("__rustc::__rust_realloc")
                || s.starts_with("__rustc::__rdl_alloc")
                || s.starts_with("__rustc::__rdl_realloc")
                || s.starts_with("__rustc::__rg_alloc")
                || s.starts_with("__rustc::__rg_realloc")
                || s.starts_with("alloc::alloc::")
                || s.starts_with("<alloc::alloc::Global>")
                || s.starts_with("<alloc::alloc::Global as ")
                || s.starts_with("core::alloc::")
                || s.starts_with("alloc::raw_vec::")
                || s.starts_with("<alloc::raw_vec::")
                || s.starts_with("alloc::boxed::")
                || s.starts_with("<alloc::boxed::Box<")
                || s.starts_with("<<alloc::boxed::Box<")
                || s.starts_with("alloc::sync::")
                || s.starts_with("<alloc::sync::Arc<")
                || s.starts_with("<<alloc::sync::Arc<")
                || s.starts_with("alloc::vec::")
                || s.starts_with("<alloc::vec::Vec<")
                || s.starts_with("alloc::string::")
                || s.starts_with("<alloc::string::String")
                || s.starts_with("alloc::slice::")
                || (s.starts_with("<[") && s.contains("to_vec"))
                || s.starts_with("alloc::collections::")
                || s.starts_with("<alloc::collections::")
                || s.starts_with("hashbrown::alloc::")
                || s.starts_with("hashbrown::raw::")
                || s.starts_with("<hashbrown::raw::")
                || s.starts_with("hashbrown::table::")
                || s.starts_with("<hashbrown::table::")
                || s.starts_with("hashbrown::map::")
                || s.starts_with("<hashbrown::map::")
                || s.starts_with("std::collections::hash::")
                || s.starts_with("<std::collections::hash::")
            {
                return true;
            }
            false
        }
        matches_one(name) || matches_one(system_name)
    }

    /// Strips leading jemalloc/Rust allocator frames from every sample in `profile`, trimming
    /// inlined allocator `Line` entries within a shared `Location` without losing the caller line,
    /// and merges samples whose stripped stacks become identical.
    pub(super) fn strip_allocator_frames_from_profile(profile: &mut protos::Profile) {
        let fn_is_alloc: HashMap<u64, bool> = profile
            .function
            .iter()
            .map(|f| {
                let name = str_at(&profile.string_table, f.name);
                let sys = str_at(&profile.string_table, f.system_name);
                (f.id, is_heap_allocator_frame(name, sys))
            })
            .collect();

        let loc_by_id: HashMap<u64, usize> = profile
            .location
            .iter()
            .enumerate()
            .map(|(idx, l)| (l.id, idx))
            .collect();
        let mut next_loc_id = profile.location.iter().map(|l| l.id).max().unwrap_or(0) + 1;
        let mut trimmed_locs: HashMap<(u64, usize), u64> = HashMap::new();

        for sample in &mut profile.sample {
            if sample.location_id.is_empty() {
                continue;
            }
            let mut stripped: Vec<u64> = Vec::with_capacity(sample.location_id.len());
            let mut stripping = true;
            for &loc_id in &sample.location_id {
                if !stripping {
                    stripped.push(loc_id);
                    continue;
                }
                let Some(&loc_idx) = loc_by_id.get(&loc_id) else {
                    stripping = false;
                    stripped.push(loc_id);
                    continue;
                };
                let loc = &profile.location[loc_idx];
                if loc.line.is_empty() {
                    // Stop stripping at unsymbolized frames rather than blindly dropping callers.
                    stripping = false;
                    stripped.push(loc_id);
                    continue;
                }
                let first_keep = loc
                    .line
                    .iter()
                    .position(|ln| !fn_is_alloc.get(&ln.function_id).copied().unwrap_or(false));
                match first_keep {
                    None => {
                        // Every inlined frame at this location is an allocator frame: drop it.
                    }
                    Some(0) => {
                        stripping = false;
                        stripped.push(loc_id);
                    }
                    Some(k) => {
                        // Leaf inlined frame(s) were allocator glue, outer inlined frame is caller.
                        stripping = false;
                        let trimmed_id = *trimmed_locs.entry((loc_id, k)).or_insert_with(|| {
                            let new_id = next_loc_id;
                            next_loc_id += 1;
                            let mut cloned = profile.location[loc_idx].clone();
                            cloned.id = new_id;
                            cloned.line = cloned.line[k..].to_vec();
                            profile.location.push(cloned);
                            new_id
                        });
                        stripped.push(trimmed_id);
                    }
                }
            }
            // Never drop all frames of a sample (preserve byte totals if a stack had only allocator frames).
            if !stripped.is_empty() {
                sample.location_id = stripped;
            }
        }

        // Merge any samples whose stacks became identical after trimming the allocator prefix.
        let mut merged: Vec<protos::Sample> = Vec::with_capacity(profile.sample.len());
        let mut seen: HashMap<SampleKey, usize> = HashMap::with_capacity(profile.sample.len());
        for s in std::mem::take(&mut profile.sample) {
            let label_key: Vec<(i64, i64, i64, i64)> = s
                .label
                .iter()
                .map(|lb| (lb.key, lb.str, lb.num, lb.num_unit))
                .collect();
            let key = (s.location_id.clone(), label_key);
            if let Some(&idx) = seen.get(&key) {
                for (dst, src) in merged[idx].value.iter_mut().zip(s.value.iter()) {
                    *dst = dst.saturating_add(*src);
                }
            } else {
                let idx = merged.len();
                seen.insert(key, idx);
                merged.push(s);
            }
        }
        profile.sample = merged;
    }

    pub(super) fn strip_heap_allocator_frames_gzipped(gzipped: &[u8]) -> Result<Vec<u8>, String> {
        let mut dec = GzDecoder::new(gzipped);
        let mut pb = Vec::new();
        dec.read_to_end(&mut pb)
            .map_err(|e| format!("decompress heap profile failed: {e}"))?;
        let mut profile = protos::Profile::decode(&pb[..])
            .map_err(|e| format!("decode heap profile failed: {e}"))?;
        strip_allocator_frames_from_profile(&mut profile);
        encode_profile_gzipped(&profile)
    }

    fn encode_profile_gzipped(profile: &protos::Profile) -> Result<Vec<u8>, String> {
        let mut pb = Vec::new();
        profile.encode(&mut pb).map_err(|e| e.to_string())?;
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        gz.write_all(&pb).map_err(|e| e.to_string())?;
        gz.finish().map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read as _;
    use std::sync::atomic::AtomicBool;

    fn test_ctx(heap_profiler: Option<HeapProfilerFn>) -> HttpStatusContext {
        HttpStatusContext {
            version: "8.0.11-TiDB-v8.5.8+tidb-rs.test".to_owned(),
            git_hash: "deadbeef".to_owned(),
            health: Arc::new(AtomicBool::new(true)),
            upgrade_guard: None,
            info_syncer: None,
            label_updater: None,
            shadow_mismatches: None,
            optimize_trace: Default::default(),
            route_trace: None,
            heap_profiler,
            max_procs_override: Some(4),
            storage: None,
            info_schema_fn: None,
            stats_handle: None,
            domain: None,
            metrics_profile_factory: None,
        }
    }

    fn req<'a>(path: &'a str, query: Option<&'a str>) -> HttpRequest<'a> {
        HttpRequest {
            method: "GET",
            path,
            query,
            content_type: None,
            body: b"",
        }
    }

    #[test]
    fn parse_cpu_profile_seconds_matches_go_with_no_upper_cap() {
        assert_eq!(
            parse_cpu_profile_seconds(&req("/debug/pprof/profile", None)),
            30
        );
        assert_eq!(
            parse_cpu_profile_seconds(&req("/debug/pprof/profile", Some("seconds=0"))),
            30
        );
        assert_eq!(
            parse_cpu_profile_seconds(&req("/debug/pprof/profile", Some("seconds=-5"))),
            30
        );
        assert_eq!(
            parse_cpu_profile_seconds(&req("/debug/pprof/profile", Some("seconds=abc"))),
            30
        );
        assert_eq!(
            parse_cpu_profile_seconds(&req("/debug/pprof/profile", Some("seconds=1"))),
            1
        );
        // Must NOT enforce any non-Go 300s cap (Lydia Must-fix #1).
        assert_eq!(
            parse_cpu_profile_seconds(&req("/debug/pprof/profile", Some("seconds=600"))),
            600
        );
    }

    #[tokio::test]
    async fn pprof_index_and_r11_404_subpaths_and_heap_fallbacks() {
        let ctx = test_ctx(None);

        // /debug/pprof/ -> 200 text/html index
        let idx = handle_pprof("", &req("/debug/pprof/", None), &ctx).await;
        assert_eq!(idx.status, 200);
        assert_eq!(idx.header("Content-Type"), Some(CONTENT_TYPE_HTML));
        assert_eq!(idx.header("X-Content-Type-Options"), Some("nosniff"));
        assert!(idx.body_str().contains("href='profile'"));
        assert!(idx.body_str().contains("href='heap'"));

        // All 8 Go-only subpaths -> 404 + X-Go-Pprof: 1 + X-Content-Type-Options: nosniff (owner ruling R11)
        for name in GO_ONLY_PPROF_SUBPATHS {
            let resp = handle_pprof(name, &req(&format!("/debug/pprof/{name}"), None), &ctx).await;
            assert_eq!(resp.status, 404, "subpath {name}");
            assert_eq!(resp.header("X-Go-Pprof"), Some("1"), "subpath {name}");
            assert_eq!(
                resp.header("X-Content-Type-Options"),
                Some("nosniff"),
                "subpath {name}"
            );
            assert_eq!(resp.header("Content-Type"), Some(CONTENT_TYPE_TEXT));
            assert!(
                resp.body_str().contains("not supported on tidb-rs"),
                "{name}"
            );
            assert!(resp.body_str().ends_with('\n'));
        }

        // Unknown subpath -> 404 Unknown profile + nosniff
        let unk = handle_pprof("nosuch", &req("/debug/pprof/nosuch", None), &ctx).await;
        assert_eq!(unk.status, 404);
        assert_eq!(unk.header("X-Go-Pprof"), Some("1"));
        assert_eq!(unk.header("X-Content-Type-Options"), Some("nosniff"));
        assert_eq!(unk.body_str(), "Unknown profile\n");

        // Heap: build-disabled -> 501 + X-Go-Pprof: 1 + nosniff
        let heap_off = handle_pprof("heap", &req("/debug/pprof/heap", None), &ctx).await;
        assert_eq!(heap_off.status, 501);
        assert_eq!(heap_off.header("X-Go-Pprof"), Some("1"));
        assert_eq!(heap_off.header("X-Content-Type-Options"), Some("nosniff"));

        // Heap: runtime prof:false -> 501 + X-Go-Pprof: 1
        let ctx_rt_off = test_ctx(Some(Arc::new(|| {
            Box::pin(async { HeapProfileOutcome::DisabledAtRuntime })
        })));
        let r = handle_pprof("heap", &req("/debug/pprof/heap", None), &ctx_rt_off).await;
        assert_eq!(r.status, 501);
        assert_eq!(r.header("X-Go-Pprof"), Some("1"));
        assert_eq!(r.header("X-Content-Type-Options"), Some("nosniff"));
        assert!(r.body_str().contains("prof:false"));

        // Heap: runtime prof_active:false -> 501 + X-Go-Pprof: 1
        let ctx_inactive = test_ctx(Some(Arc::new(|| {
            Box::pin(async { HeapProfileOutcome::InactiveAtRuntime })
        })));
        let r = handle_pprof("heap", &req("/debug/pprof/heap", None), &ctx_inactive).await;
        assert_eq!(r.status, 501);
        assert_eq!(r.header("X-Go-Pprof"), Some("1"));
        assert!(r.body_str().contains("prof_active:false"));

        // Heap: ?debug=1 -> 501 + X-Go-Pprof: 1 (even when active)
        let ctx_ok = test_ctx(Some(Arc::new(|| {
            Box::pin(async { HeapProfileOutcome::Ok(vec![0x1f, 0x8b, 0x08]) })
        })));
        let r_dbg = handle_pprof("heap", &req("/debug/pprof/heap", Some("debug=1")), &ctx_ok).await;
        assert_eq!(r_dbg.status, 501);
        assert_eq!(r_dbg.header("X-Go-Pprof"), Some("1"));
        assert_eq!(r_dbg.header("X-Content-Type-Options"), Some("nosniff"));

        // Heap: active + ?gc=1 (ignored) -> 200 application/octet-stream + Content-Disposition
        let r_ok = handle_pprof("heap", &req("/debug/pprof/heap", Some("gc=1")), &ctx_ok).await;
        assert_eq!(r_ok.status, 200);
        assert_eq!(r_ok.header("Content-Type"), Some(CONTENT_TYPE_OCTET_STREAM));
        assert_eq!(r_ok.header("X-Content-Type-Options"), Some("nosniff"));
        assert_eq!(
            r_ok.header("Content-Disposition"),
            Some("attachment; filename=\"heap\"")
        );
        assert_eq!(r_ok.body, vec![0x1f, 0x8b, 0x08]);
    }

    #[cfg(unix)]
    static CPU_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[cfg(unix)]
    #[tokio::test]
    async fn concurrent_cpu_profiles_both_succeed_with_valid_gzipped_pprof() {
        let _guard = CPU_TEST_LOCK.lock().await;
        let ctx = test_ctx(None);
        let r1 = req("/debug/pprof/profile", Some("seconds=1"));
        let r2 = req("/debug/pprof/profile", Some("seconds=1"));

        // Simulate concurrent continuous profiling + manual Dashboard profiling: BOTH must return 200.
        let (resp1, resp2) = tokio::join!(
            handle_pprof("profile", &r1, &ctx),
            handle_pprof("profile", &r2, &ctx),
        );

        for (idx, resp) in [(1, resp1), (2, resp2)] {
            assert_eq!(resp.status, 200, "concurrent profile #{idx} must succeed");
            assert_eq!(resp.header("Content-Type"), Some(CONTENT_TYPE_OCTET_STREAM));
            assert_eq!(
                resp.header("Content-Disposition"),
                Some("attachment; filename=\"profile\"")
            );
            assert_eq!(resp.header("X-Content-Type-Options"), Some("nosniff"));

            // Decompress gzip and verify valid pprof::protos::Profile protobuf.
            let mut dec = flate2::read::GzDecoder::new(&resp.body[..]);
            let mut pb = Vec::new();
            dec.read_to_end(&mut pb)
                .expect("CPU profile body must be valid gzip");
            let profile = <pprof::protos::Profile as pprof::protos::Message>::decode(&pb[..])
                .expect("CPU profile gzip payload must be valid pprof protobuf");
            assert!(
                !profile.string_table.is_empty(),
                "pprof string_table must be non-empty"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn merge_pprof_profiles_sums_overlapping_samples_and_duration() {
        use pprof::protos;
        let round1 = Arc::new(protos::Profile {
            string_table: vec![
                "".into(),
                "samples".into(),
                "count".into(),
                "cpu".into(),
                "nanoseconds".into(),
                "foo".into(),
                "foo.rs".into(),
                "thread".into(),
                "w1".into(),
            ],
            sample_type: vec![
                protos::ValueType { ty: 1, unit: 2 },
                protos::ValueType { ty: 3, unit: 4 },
            ],
            period_type: Some(protos::ValueType { ty: 3, unit: 4 }),
            period: 10_000_000,
            time_nanos: 1_000,
            duration_nanos: 1_000_000_000,
            function: vec![protos::Function {
                id: 1,
                name: 5,
                system_name: 5,
                filename: 6,
                start_line: 0,
            }],
            location: vec![protos::Location {
                id: 1,
                mapping_id: 0,
                address: 0,
                line: vec![protos::Line {
                    function_id: 1,
                    line: 42,
                }],
                is_folded: false,
            }],
            sample: vec![protos::Sample {
                location_id: vec![1],
                value: vec![3, 30_000_000],
                label: vec![protos::Label {
                    key: 7,
                    str: 8,
                    num: 0,
                    num_unit: 0,
                }],
            }],
            ..Default::default()
        });
        let round2 = Arc::new(protos::Profile {
            string_table: vec![
                "".into(),
                "samples".into(),
                "count".into(),
                "cpu".into(),
                "nanoseconds".into(),
                "foo".into(),
                "foo.rs".into(),
                "bar".into(),
                "bar.rs".into(),
                "thread".into(),
                "w1".into(),
            ],
            sample_type: vec![
                protos::ValueType { ty: 1, unit: 2 },
                protos::ValueType { ty: 3, unit: 4 },
            ],
            period_type: Some(protos::ValueType { ty: 3, unit: 4 }),
            period: 10_000_000,
            time_nanos: 2_000,
            duration_nanos: 1_000_000_000,
            function: vec![
                protos::Function {
                    id: 1,
                    name: 5,
                    system_name: 5,
                    filename: 6,
                    start_line: 0,
                },
                protos::Function {
                    id: 2,
                    name: 7,
                    system_name: 7,
                    filename: 8,
                    start_line: 0,
                },
            ],
            location: vec![
                protos::Location {
                    id: 1,
                    mapping_id: 0,
                    address: 0,
                    line: vec![protos::Line {
                        function_id: 1,
                        line: 42,
                    }],
                    is_folded: false,
                },
                protos::Location {
                    id: 2,
                    mapping_id: 0,
                    address: 0,
                    line: vec![protos::Line {
                        function_id: 2,
                        line: 99,
                    }],
                    is_folded: false,
                },
            ],
            sample: vec![
                protos::Sample {
                    location_id: vec![1],
                    value: vec![2, 20_000_000],
                    label: vec![protos::Label {
                        key: 9,
                        str: 10,
                        num: 0,
                        num_unit: 0,
                    }],
                },
                protos::Sample {
                    location_id: vec![2],
                    value: vec![1, 10_000_000],
                    label: vec![protos::Label {
                        key: 9,
                        str: 10,
                        num: 0,
                        num_unit: 0,
                    }],
                },
            ],
            ..Default::default()
        });

        let merged = unix_cpu::merge_pprof_profiles(&[Arc::clone(&round1), round2]).unwrap();
        assert_eq!(merged.duration_nanos, 2_000_000_000);
        assert_eq!(merged.time_nanos, 1_000);
        assert_eq!(merged.function.len(), 2);
        assert_eq!(merged.location.len(), 2);
        assert_eq!(merged.sample.len(), 2);
        assert_eq!(merged.sample[0].value, vec![5, 50_000_000]);
        assert_eq!(merged.sample[1].value, vec![1, 10_000_000]);

        // Incremental accumulator bounds table sizes to O(distinct stacks), independent of rounds.
        let mut acc = unix_cpu::ProfileAccumulator::new();
        for _ in 0..200 {
            acc.merge_round(&round1);
        }
        let bounded = acc.into_profile().unwrap();
        assert_eq!(bounded.duration_nanos, 200_000_000_000);
        assert_eq!(bounded.function.len(), 1);
        assert_eq!(bounded.location.len(), 1);
        assert_eq!(bounded.sample.len(), 1);
        assert_eq!(bounded.sample[0].value, vec![600, 6_000_000_000]);
    }

    #[cfg(unix)]
    #[test]
    fn strip_heap_allocator_frames_trims_jemalloc_and_inlined_alloc_prefix() {
        use pprof::protos;
        let mut profile = protos::Profile {
            string_table: vec![
                "".into(),
                "inuse_space".into(),
                "bytes".into(),
                "prof_backtrace_impl".into(),
                "_rjem_je_prof_tctx_create".into(),
                "<tikv_jemallocator::Jemalloc as core::alloc::global::GlobalAlloc>::alloc".into(),
                "__rustc::__rust_alloc".into(),
                "<alloc::alloc::Global>::alloc_impl".into(),
                "tidb_executor::table_reader::read_batch".into(),
                "tidb_session::execute".into(),
            ],
            sample_type: vec![protos::ValueType { ty: 1, unit: 2 }],
            function: vec![
                protos::Function {
                    id: 1,
                    name: 3,
                    system_name: 3,
                    ..Default::default()
                },
                protos::Function {
                    id: 2,
                    name: 4,
                    system_name: 4,
                    ..Default::default()
                },
                protos::Function {
                    id: 3,
                    name: 5,
                    system_name: 5,
                    ..Default::default()
                },
                protos::Function {
                    id: 4,
                    name: 6,
                    system_name: 6,
                    ..Default::default()
                },
                protos::Function {
                    id: 5,
                    name: 7,
                    system_name: 7,
                    ..Default::default()
                },
                protos::Function {
                    id: 6,
                    name: 8,
                    system_name: 8,
                    ..Default::default()
                },
                protos::Function {
                    id: 7,
                    name: 9,
                    system_name: 9,
                    ..Default::default()
                },
            ],
            location: vec![
                protos::Location {
                    id: 1,
                    line: vec![protos::Line {
                        function_id: 1,
                        line: 10,
                    }],
                    ..Default::default()
                },
                protos::Location {
                    id: 2,
                    line: vec![
                        protos::Line {
                            function_id: 2,
                            line: 20,
                        },
                        protos::Line {
                            function_id: 3,
                            line: 30,
                        },
                    ],
                    ..Default::default()
                },
                // Inlined `__rustc::__rust_alloc` + `<alloc::alloc::Global>::alloc_impl` inside `read_batch` at the same PC:
                protos::Location {
                    id: 3,
                    line: vec![
                        protos::Line {
                            function_id: 4,
                            line: 40,
                        },
                        protos::Line {
                            function_id: 5,
                            line: 45,
                        },
                        protos::Line {
                            function_id: 6,
                            line: 50,
                        },
                    ],
                    ..Default::default()
                },
                protos::Location {
                    id: 4,
                    line: vec![protos::Line {
                        function_id: 7,
                        line: 60,
                    }],
                    ..Default::default()
                },
            ],
            sample: vec![
                // Sample 1: allocator locations [1, 2] + mixed inlined location [3] + caller [4]
                protos::Sample {
                    location_id: vec![1, 2, 3, 4],
                    value: vec![1024],
                    label: Vec::new(),
                },
                // Sample 2: different allocator prefix [1] + same mixed location [3] + caller [4] -> merges with Sample 1
                protos::Sample {
                    location_id: vec![1, 3, 4],
                    value: vec![2048],
                    label: Vec::new(),
                },
                // Sample 3: allocator-only stack is preserved intact so total bytes are never lost
                protos::Sample {
                    location_id: vec![1],
                    value: vec![64],
                    label: Vec::new(),
                },
            ],
            ..Default::default()
        };

        unix_cpu::strip_allocator_frames_from_profile(&mut profile);
        assert_eq!(profile.sample.len(), 2);

        // Samples 1 & 2 merged with trimmed leaf pointing to `read_batch` (fn 6), then `execute` (loc 4).
        let s0 = &profile.sample[0];
        assert_eq!(s0.value, vec![3072]);
        assert_eq!(s0.location_id.len(), 2);
        assert_eq!(s0.location_id[1], 4);
        let leaf_loc = profile
            .location
            .iter()
            .find(|l| l.id == s0.location_id[0])
            .unwrap();
        assert_eq!(leaf_loc.line.len(), 1);
        assert_eq!(leaf_loc.line[0].function_id, 6);

        // Allocator-only sample retained its bytes.
        assert_eq!(profile.sample[1].value, vec![64]);
        assert_eq!(profile.sample[1].location_id, vec![1]);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dropping_last_consumer_stops_background_sampler() {
        let _guard = CPU_TEST_LOCK.lock().await;
        let ctx = test_ctx(None);
        let r = req("/debug/pprof/profile", Some("seconds=30"));
        let res = tokio::time::timeout(
            std::time::Duration::from_millis(150),
            handle_pprof("profile", &r, &ctx),
        )
        .await;
        assert!(res.is_err(), "30s profile should time out at 150ms");

        // Wait for the background sampler thread's exit notification (with a generous 10s cap
        // that still sits well below the 30s profile duration to prove early stop without
        // flaking under loaded CI runners).
        assert!(
            unix_cpu::GLOBAL_CPU_PROFILER
                .wait_until_stopped(std::time::Duration::from_secs(10))
                .await,
            "background cpu-profiler thread must stop after last consumer drops"
        );
    }

    #[cfg(unix)]
    #[test]
    fn build_round_profile_emits_lost_profile_event_and_merges_across_rounds() {
        use std::collections::HashMap;
        use std::time::{Duration, SystemTime};

        let raw = HashMap::new();
        let mut sym_cache = HashMap::new();
        let round1 = unix_cpu::build_round_profile(
            &raw,
            &mut sym_cache,
            100,
            SystemTime::UNIX_EPOCH + Duration::from_secs(10),
            Duration::from_secs(1),
            7,
        );
        let round2 = unix_cpu::build_round_profile(
            &raw,
            &mut sym_cache,
            100,
            SystemTime::UNIX_EPOCH + Duration::from_secs(11),
            Duration::from_secs(1),
            5,
        );

        let mut acc = unix_cpu::ProfileAccumulator::new();
        acc.merge_round(&round1);
        acc.merge_round(&round2);
        let merged = acc.into_profile().unwrap();

        assert_eq!(merged.sample.len(), 1);
        assert_eq!(merged.sample[0].value, vec![12, 120_000_000]);
        assert!(
            merged
                .string_table
                .iter()
                .any(|s| s == "runtime/pprof.lostProfileEvent"),
            "expected synthetic runtime/pprof.lostProfileEvent function in merged profile"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn overlapping_and_staggered_http_profiles_share_single_session_and_restart_cleanly() {
        use std::io::Read as _;

        use flate2::read::GzDecoder;
        use pprof::protos;
        use pprof::protos::Message as _;

        let _guard = CPU_TEST_LOCK.lock().await;
        // Ensure no previous test left the sampler running.
        assert!(
            unix_cpu::GLOBAL_CPU_PROFILER
                .wait_until_stopped(std::time::Duration::from_secs(10))
                .await
        );

        let gen_before = unix_cpu::GLOBAL_CPU_PROFILER.generation();
        let ctx = test_ctx(None);

        // Start a 3s profile first.
        let long_task = tokio::spawn({
            let ctx = ctx.clone();
            async move {
                let r = req("/debug/pprof/profile", Some("seconds=3"));
                handle_pprof("profile", &r, &ctx).await
            }
        });

        // Wait until the background sampler thread has started for the 3s request.
        tokio::time::sleep(std::time::Duration::from_millis(350)).await;
        assert!(
            unix_cpu::GLOBAL_CPU_PROFILER.is_running(),
            "sampler should be running for active 3s profile"
        );
        let gen_during = unix_cpu::GLOBAL_CPU_PROFILER.generation();
        assert_eq!(
            gen_during,
            gen_before + 1,
            "3s profile should start exactly one sampler generation"
        );

        // Stagger an overlapping 1s profile while the 3s profile is in flight.
        let r_short = req("/debug/pprof/profile", Some("seconds=1"));
        let short_resp = handle_pprof("profile", &r_short, &ctx).await;
        assert_eq!(
            short_resp.status, 200,
            "overlapping 1s profile must succeed"
        );
        assert!(
            unix_cpu::GLOBAL_CPU_PROFILER.is_running(),
            "sampler must stay running while 3s profile is still active"
        );
        assert_eq!(
            unix_cpu::GLOBAL_CPU_PROFILER.generation(),
            gen_during,
            "overlapping profile must share the single active sampler generation"
        );

        // Wait for the 3s profile to complete.
        let long_resp = long_task.await.unwrap();
        assert_eq!(long_resp.status, 200, "3s profile must succeed");
        assert_eq!(
            unix_cpu::GLOBAL_CPU_PROFILER.generation(),
            gen_during,
            "no extra sampler generation should start while 3s profile ran"
        );

        // Decode both gzipped profiles and verify valid pprof payloads.
        for (label, body, min_dur_ns) in [
            ("1s", &short_resp.body, 500_000_000i64),
            ("3s", &long_resp.body, 2_000_000_000i64),
        ] {
            let mut decoder = GzDecoder::new(body.as_slice());
            let mut decoded = Vec::new();
            decoder.read_to_end(&mut decoded).unwrap();
            let profile = protos::Profile::decode(decoded.as_slice()).unwrap();
            assert!(
                profile.duration_nanos >= min_dur_ns,
                "{label} profile duration_nanos {} below expected {}",
                profile.duration_nanos,
                min_dur_ns
            );
        }

        // Wait for the sampler to stop after the last consumer exits.
        assert!(
            unix_cpu::GLOBAL_CPU_PROFILER
                .wait_until_stopped(std::time::Duration::from_secs(10))
                .await,
            "sampler must stop cleanly after last overlapping consumer finishes"
        );

        // Immediately start a brand-new 1s profile right after stop — must not hit AlreadyRunning.
        let r_restart = req("/debug/pprof/profile", Some("seconds=1"));
        let restart_resp = handle_pprof("profile", &r_restart, &ctx).await;
        assert_eq!(
            restart_resp.status,
            200,
            "immediate restart after stop must succeed without AlreadyRunning: {:?}",
            String::from_utf8_lossy(&restart_resp.body)
        );
        assert_eq!(
            unix_cpu::GLOBAL_CPU_PROFILER.generation(),
            gen_during + 1,
            "restarted profile should advance generation cleanly"
        );
        assert!(
            unix_cpu::GLOBAL_CPU_PROFILER
                .wait_until_stopped(std::time::Duration::from_secs(10))
                .await,
            "sampler must stop cleanly after restarted profile finishes"
        );
    }
}
