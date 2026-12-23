//! Unix (`linux` / `macos`) `SIGPROF` + `ITIMER_PROF` implementation for [`CpuSamplerSession`].
//!
//! All `unsafe` blocks are isolated in this module and carry explicit `// SAFETY:` proofs.

use std::cell::UnsafeCell;
use std::collections::HashMap;
use std::ffi::c_void;
use std::os::raw::c_int;
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU64, AtomicUsize, Ordering};

use findshlibs::{Segment, SharedLibrary, TargetSharedLibrary};

use crate::{
    BUFFER_WORDS_PER_SLOT, DrainStats, MAX_DEPTH, MAX_THREAD_NAME, RawStackKey, ResolvedFrame,
    ResolvedSymbol, SamplerError,
};

const MAX_FREQUENCY_HZ: i32 = 10_000;
const RECORD_HEADER_WORDS: usize = 4;

/// Ensures at most one active [`CpuSamplerSession`] in the process.
static SESSION_ACTIVE: AtomicBool = AtomicBool::new(false);

/// Pointer to the heap-allocated [`SamplerState`] owned by the live [`CpuSamplerSession`].
/// Null whenever no session is active.
static ACTIVE_STATE: AtomicPtr<SamplerState> = AtomicPtr::new(ptr::null_mut());

/// Count of `SIGPROF` handlers currently executing. `Drop` spins until this reaches `0` after
/// disarming `ITIMER_PROF` and installing `SIG_IGN`, guaranteeing no handler dereferences
/// `ACTIVE_STATE` while it is being freed.
static IN_FLIGHT_SIGNALS: AtomicUsize = AtomicUsize::new(0);

/// Non-blocking atomic try-guard serializing `backtrace::trace_unsynchronized` and buffer writes
/// across concurrent threads receiving `SIGPROF` simultaneously (matching `pprof-rs`'s
/// `PROFILER.try_write()` safety guarantee without any spin-wait or reader contention).
static SIGNAL_UNWIND_BUSY: AtomicBool = AtomicBool::new(false);

struct SampleSlot {
    words: Box<[UnsafeCell<usize>]>,
    write_pos: AtomicUsize,
    writers: AtomicUsize,
}

// SAFETY: Concurrent access to `words` is strictly partitioned by the single-writer
// `SIGNAL_UNWIND_BUSY` guard (writers only touch `cur..cur+rec_len` before publishing `write_pos`
// with `Release`) and the double-buffer Dekker `SeqCst` handshake (`writers.fetch_add(1, SeqCst)`
// -> `active_idx.load(SeqCst)` in the handler vs `active_idx.store(new_idx, SeqCst)` ->
// `writers.load(SeqCst)` in `drain_into`). Under `SeqCst` total order, once the drainer observes
// `writers == 0` after flipping `active_idx`, no writer can enter this slot until a subsequent
// flip, giving the drainer exclusive access to `words` and `write_pos`.
unsafe impl Sync for SampleSlot {}

impl SampleSlot {
    // glue: allocate one fixed-capacity sample buffer slot
    fn new(capacity_words: usize) -> Self {
        let mut v = Vec::with_capacity(capacity_words);
        v.resize_with(capacity_words, || UnsafeCell::new(0));
        Self {
            words: v.into_boxed_slice(),
            write_pos: AtomicUsize::new(0),
            writers: AtomicUsize::new(0),
        }
    }

    /// Appends one variable-length `[header, tid, name_w0, name_w1, ip_0..ip_{depth-1}]` record
    /// into this slot. Returns `false` if the slot does not have room (without partial writes).
    ///
    /// # Safety
    /// Caller must guarantee exclusive writer access to `words[write_pos..]` (either in the
    /// `SIGPROF` handler while holding `SIGNAL_UNWIND_BUSY` and `self.writers > 0` after the
    /// `SeqCst` slot-flip handshake, or in a single-threaded unit test owning `self`).
    // glue: shared record append helper used by signal handler and unit tests
    #[inline]
    unsafe fn try_append(
        &self,
        tid: u64,
        name: &[u8; MAX_THREAD_NAME],
        name_len: usize,
        ips: &[usize],
    ) -> bool {
        let depth = ips.len().min(MAX_DEPTH);
        if depth == 0 {
            return false;
        }
        let clamped_name_len = name_len.min(MAX_THREAD_NAME);
        let rec_len = RECORD_HEADER_WORDS + depth;
        let cur = self.write_pos.load(Ordering::Relaxed);
        if cur.saturating_add(rec_len) > self.words.len() {
            return false;
        }
        let name_w0 = u64::from_ne_bytes([
            name[0], name[1], name[2], name[3], name[4], name[5], name[6], name[7],
        ]) as usize;
        let name_w1 = u64::from_ne_bytes([
            name[8], name[9], name[10], name[11], name[12], name[13], name[14], name[15],
        ]) as usize;
        let header = (depth << 8) | (clamped_name_len & 0xff);
        // SAFETY: Caller guarantees exclusive writer access to `cur..cur + rec_len`, and
        // `cur + rec_len <= self.words.len()` was verified above.
        unsafe {
            *self.words[cur].get() = header;
            *self.words[cur + 1].get() = tid as usize;
            *self.words[cur + 2].get() = name_w0;
            *self.words[cur + 3].get() = name_w1;
            for (i, &ip) in ips.iter().take(depth).enumerate() {
                *self.words[cur + RECORD_HEADER_WORDS + i].get() = ip;
            }
        }
        self.write_pos.store(cur + rec_len, Ordering::Release);
        true
    }

    /// Reads all complete records from this inactive slot into `out` and resets `write_pos` to 0.
    ///
    /// # Safety
    /// Caller must guarantee exclusive access to this slot (the slot is inactive and
    /// `self.writers.load(Ordering::SeqCst) == 0` after the `SeqCst` flip, or single-threaded
    /// unit test).
    // glue: shared record drain helper used by CpuSamplerSession and unit tests
    unsafe fn drain_records(&self, out: &mut HashMap<RawStackKey, u64>) -> u64 {
        let written = self.write_pos.load(Ordering::Acquire).min(self.words.len());
        let mut cursor = 0usize;
        let mut samples = 0u64;
        while cursor + RECORD_HEADER_WORDS <= written {
            // SAFETY: Caller guarantees exclusive read access to `self.words[0..written]`.
            let (header, tid, name_w0, name_w1) = unsafe {
                (
                    *self.words[cursor].get(),
                    *self.words[cursor + 1].get() as u64,
                    *self.words[cursor + 2].get() as u64,
                    *self.words[cursor + 3].get() as u64,
                )
            };
            let depth = header >> 8;
            let name_len = (header & 0xff).min(MAX_THREAD_NAME) as u8;
            if depth == 0 || depth > MAX_DEPTH {
                break;
            }
            let rec_end = cursor + RECORD_HEADER_WORDS + depth;
            if rec_end > written {
                break;
            }
            let mut ips = Vec::with_capacity(depth);
            for i in 0..depth {
                // SAFETY: `cursor + RECORD_HEADER_WORDS + i < rec_end <= written <= self.words.len()`.
                let ip = unsafe { *self.words[cursor + RECORD_HEADER_WORDS + i].get() };
                ips.push(ip);
            }
            let mut thread_name = [0u8; MAX_THREAD_NAME];
            thread_name[0..8].copy_from_slice(&name_w0.to_ne_bytes());
            thread_name[8..16].copy_from_slice(&name_w1.to_ne_bytes());

            let key = RawStackKey {
                ips,
                thread_id: tid,
                thread_name,
                thread_name_len: name_len,
            };
            *out.entry(key).or_insert(0) += 1;
            samples += 1;
            cursor = rec_end;
        }
        self.write_pos.store(0, Ordering::Release);
        samples
    }
}

struct SamplerState {
    buffers: [SampleSlot; 2],
    active_idx: AtomicUsize,
    blocklist_segments: Box<[(usize, usize)]>,
    excluded_tid: AtomicU64,
    dropped_buffer_full: AtomicU64,
    dropped_unwind_busy: AtomicU64,
    observed_samples: AtomicU64,
}

impl SamplerState {
    // glue: check if interrupted PC falls inside a blocklisted shared-object segment
    #[inline]
    fn is_blocklisted(&self, addr: usize) -> bool {
        if addr == 0 {
            return false;
        }
        for &(start, end) in &self.blocklist_segments {
            if addr >= start && addr < end {
                return true;
            }
        }
        false
    }
}

/// Guard restoring thread-local `errno` on every signal-handler exit path.
struct ErrnoGuard(c_int);

impl ErrnoGuard {
    // glue: save thread-local errno in signal handler
    #[inline]
    fn new() -> Self {
        // SAFETY: `__errno_location` (Linux) / `__error` (macOS) returns a valid pointer to the
        // calling thread's `errno` and is async-signal-safe.
        let saved = unsafe { *errno_ptr() };
        Self(saved)
    }
}

impl Drop for ErrnoGuard {
    // glue: restore thread-local errno on signal-handler exit
    #[inline]
    fn drop(&mut self) {
        // SAFETY: `errno_ptr()` points to this thread's `errno`; restoring the saved value keeps
        // interrupted syscalls/libc callers unaffected by the signal handler.
        unsafe {
            *errno_ptr() = self.0;
        }
    }
}

// glue: platform-specific thread-local errno pointer
#[cfg(target_os = "linux")]
#[inline]
unsafe fn errno_ptr() -> *mut c_int {
    // SAFETY: libc guarantees `__errno_location` returns a valid non-null thread-local pointer.
    unsafe { libc::__errno_location() }
}

// glue: platform-specific thread-local errno pointer
#[cfg(target_os = "macos")]
#[inline]
unsafe fn errno_ptr() -> *mut c_int {
    // SAFETY: libc guarantees `__error` returns a valid non-null thread-local pointer.
    unsafe { libc::__error() }
}

/// RAII guard tracking in-flight `SIGPROF` handler invocations.
struct InFlightGuard;

impl InFlightGuard {
    // glue: increment in-flight signal handler counter
    #[inline]
    fn enter() -> Self {
        // `SeqCst` pairs with `ACTIVE_STATE.load(SeqCst)` here and with
        // `ACTIVE_STATE.store(null, SeqCst)` -> `IN_FLIGHT_SIGNALS.load(SeqCst)` in
        // `cleanup_state` (Dekker store-then-load handshake).
        IN_FLIGHT_SIGNALS.fetch_add(1, Ordering::SeqCst);
        Self
    }
}

impl Drop for InFlightGuard {
    // glue: decrement in-flight signal handler counter
    #[inline]
    fn drop(&mut self) {
        IN_FLIGHT_SIGNALS.fetch_sub(1, Ordering::Release);
    }
}

/// RAII guard releasing `SIGNAL_UNWIND_BUSY` on exit.
struct UnwindBusyGuard;

impl Drop for UnwindBusyGuard {
    // glue: release non-blocking unwind busy flag
    #[inline]
    fn drop(&mut self) {
        SIGNAL_UNWIND_BUSY.store(false, Ordering::Release);
    }
}

/// RAII guard tracking an active writer inside a [`SampleSlot`].
struct SlotWriterGuard<'a>(&'a SampleSlot);

impl Drop for SlotWriterGuard<'_> {
    // glue: release slot writer count
    #[inline]
    fn drop(&mut self) {
        self.0.writers.fetch_sub(1, Ordering::Release);
    }
}

/// Extracts the interrupted instruction pointer from a POSIX `ucontext_t`.
// glue: platform-specific ucontext PC extraction
#[inline]
unsafe fn extract_pc(ucontext: *mut c_void) -> usize {
    if ucontext.is_null() {
        return 0;
    }
    let uc = ucontext as *const libc::ucontext_t;

    #[cfg(all(target_arch = "x86_64", target_os = "linux"))]
    {
        // SAFETY: The kernel passes a valid `ucontext_t` to `SA_SIGINFO` signal handlers.
        unsafe { (*uc).uc_mcontext.gregs[libc::REG_RIP as usize] as usize }
    }

    #[cfg(all(target_arch = "aarch64", target_os = "linux"))]
    {
        // SAFETY: The kernel passes a valid `ucontext_t` to `SA_SIGINFO` signal handlers.
        unsafe { (*uc).uc_mcontext.pc as usize }
    }

    #[cfg(all(target_arch = "riscv64", target_os = "linux"))]
    {
        // SAFETY: The kernel passes a valid `ucontext_t` to `SA_SIGINFO` signal handlers.
        unsafe { (*uc).uc_mcontext.__gregs[libc::REG_PC] as usize }
    }

    #[cfg(all(target_arch = "loongarch64", target_os = "linux"))]
    {
        // SAFETY: The kernel passes a valid `ucontext_t` to `SA_SIGINFO` signal handlers.
        unsafe { (*uc).uc_mcontext.__pc as usize }
    }

    #[cfg(all(target_arch = "x86_64", target_os = "macos"))]
    {
        // SAFETY: The kernel passes a valid `ucontext_t` to `SA_SIGINFO` signal handlers;
        // `uc_mcontext` is null-checked before dereferencing.
        unsafe {
            let mctx = (*uc).uc_mcontext;
            if mctx.is_null() {
                0
            } else {
                (*mctx).__ss.__rip as usize
            }
        }
    }

    #[cfg(all(target_arch = "aarch64", target_os = "macos"))]
    {
        // SAFETY: The kernel passes a valid `ucontext_t` to `SA_SIGINFO` signal handlers;
        // `uc_mcontext` is null-checked before dereferencing.
        unsafe {
            let mctx = (*uc).uc_mcontext;
            if mctx.is_null() {
                0
            } else {
                (*mctx).__ss.__pc as usize
            }
        }
    }
}

/// Writes the current thread's name into `out` (async-signal-safe, zero heap allocation) and
/// returns its byte length (`<= MAX_THREAD_NAME`).
// glue: async-signal-safe thread name query
#[inline]
fn read_thread_name(current_thread: libc::pthread_t, out: &mut [u8; MAX_THREAD_NAME]) -> usize {
    #[cfg(target_os = "linux")]
    let ok = {
        let _ = current_thread;
        // SAFETY: `PR_GET_NAME` writes at most 16 bytes (NUL-terminated) into `out` via a single
        // kernel syscall with no heap allocation or `/proc` file open.
        unsafe { libc::prctl(libc::PR_GET_NAME, out.as_mut_ptr(), 0, 0, 0) == 0 }
    };

    #[cfg(target_os = "macos")]
    let ok = {
        // SAFETY: `out` is a valid 16-byte buffer; macOS `pthread_getname_np` reads the
        // thread-local pthread struct in memory without allocating.
        unsafe {
            libc::pthread_getname_np(
                current_thread,
                out.as_mut_ptr() as *mut libc::c_char,
                MAX_THREAD_NAME,
            ) == 0
        }
    };

    if ok {
        let len = out.iter().position(|&b| b == 0).unwrap_or(MAX_THREAD_NAME);
        if len > 0 {
            return len;
        }
    }

    // Leave empty so `RawStackKey::thread_name_or_id()` formats `ThreadId(<tid>)`, matching
    // `pprof-rs` and avoiding 16-byte truncation of 64-bit `pthread_t` pointers on Linux.
    0
}

/// Async-signal-safe `SIGPROF` handler.
///
/// Uses `#[unsafe(no_mangle)]` so symbolization recognizes and strips this frame (plus its
/// adjacent signal trampoline frame) cleanly, matching `pprof-rs`.
// glue: SIGPROF signal handler
#[unsafe(no_mangle)]
extern "C" fn tidb_cpu_prof_signal_handler(
    _signal: c_int,
    _siginfo: *mut libc::siginfo_t,
    ucontext: *mut c_void,
) {
    let _errno = ErrnoGuard::new();
    let _in_flight = InFlightGuard::enter();

    let state_ptr = ACTIVE_STATE.load(Ordering::SeqCst);
    if state_ptr.is_null() {
        return;
    }
    // SAFETY: Dekker `SeqCst` handshake with `cleanup_state`:
    //   * Handler: `IN_FLIGHT_SIGNALS.fetch_add(1, SeqCst)` then `ACTIVE_STATE.load(SeqCst)`.
    //   * Shutdown: `ACTIVE_STATE.store(null, SeqCst)` then `IN_FLIGHT_SIGNALS.load(SeqCst)`.
    // Under the `SeqCst` total order, it is impossible for `cleanup_state` to observe
    // `IN_FLIGHT_SIGNALS == 0` while this handler observes a non-null `state_ptr`. Therefore
    // `state_ptr` remains valid for the entire lifetime of `_in_flight`.
    let state = unsafe { &*state_ptr };

    // SAFETY: `pthread_self()` is async-signal-safe on POSIX systems.
    let current_thread = unsafe { libc::pthread_self() };
    let tid = current_thread as usize as u64;
    let excluded = state.excluded_tid.load(Ordering::Relaxed);
    if excluded != 0 && tid == excluded {
        return;
    }

    // SAFETY: `ucontext` is provided by the OS kernel for an `SA_SIGINFO` signal handler.
    let pc = unsafe { extract_pc(ucontext) };
    if state.is_blocklisted(pc) {
        return;
    }

    if SIGNAL_UNWIND_BUSY
        .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
        .is_err()
    {
        state.observed_samples.fetch_add(1, Ordering::Relaxed);
        state.dropped_unwind_busy.fetch_add(1, Ordering::Relaxed);
        return;
    }
    let _unwind_guard = UnwindBusyGuard;

    let mut ips = [0usize; MAX_DEPTH];
    let mut depth = 0usize;
    // SAFETY: Exact unwinding primitive used by `pprof-rs` (`backtrace::trace_unsynchronized`);
    // serialized by `SIGNAL_UNWIND_BUSY`, protected against `libc`/`libgcc` unwinding via the
    // `ucontext` PC blocklist, and writes only into the stack-local `ips` array.
    unsafe {
        backtrace::trace_unsynchronized(|frame| {
            if depth < MAX_DEPTH {
                let ip = frame.ip() as usize;
                if ip != 0 {
                    ips[depth] = ip;
                    depth += 1;
                }
                depth < MAX_DEPTH
            } else {
                false
            }
        });
    }
    if depth == 0 {
        return;
    }

    let mut name = [0u8; MAX_THREAD_NAME];
    let name_len = read_thread_name(current_thread, &mut name);

    // Acquire the active double-buffer slot via the `SeqCst` Dekker handshake:
    //   * Handler: `writers.fetch_add(1, SeqCst)` then `active_idx.load(SeqCst)`.
    //   * Drainer: `active_idx.store(new_idx, SeqCst)` then `writers.load(SeqCst)`.
    let slot_idx = loop {
        let idx = state.active_idx.load(Ordering::Acquire);
        state.buffers[idx].writers.fetch_add(1, Ordering::SeqCst);
        if state.active_idx.load(Ordering::SeqCst) == idx {
            break idx;
        }
        state.buffers[idx].writers.fetch_sub(1, Ordering::Release);
    };
    let slot = &state.buffers[slot_idx];
    let _slot_guard = SlotWriterGuard(slot);

    state.observed_samples.fetch_add(1, Ordering::Relaxed);
    // SAFETY: `SIGNAL_UNWIND_BUSY` ensures we are the sole writer, and the `SeqCst` handshake
    // above guarantees `drain_into` cannot read `slot` while `_slot_guard` holds `writers > 0`.
    if !unsafe { slot.try_append(tid, &name, name_len, &ips[..depth]) } {
        state.dropped_buffer_full.fetch_add(1, Ordering::Relaxed);
    }
}

// glue: resolve shared-object address ranges for signal-handler blocklist once per session
fn collect_blocklist_segments(blocklist: &[&str]) -> Box<[(usize, usize)]> {
    let mut segments = Vec::new();
    if blocklist.is_empty() {
        return segments.into_boxed_slice();
    }
    TargetSharedLibrary::each(|shlib| {
        let Some(name) = shlib.name().to_str() else {
            return;
        };
        if blocklist.iter().any(|blocked| name.contains(blocked)) {
            for seg in shlib.segments() {
                let start = seg.actual_virtual_memory_address(shlib).0;
                let end = start.saturating_add(seg.len());
                segments.push((start, end));
            }
        }
    });
    segments.into_boxed_slice()
}

// glue: install SIGPROF handler
fn install_signal_handler() -> Result<(), SamplerError> {
    // SAFETY: Zero-initialized `libc::sigaction` is valid on Linux and macOS; `sigemptyset`
    // initializes `sa_mask`; `SA_SIGINFO | SA_RESTART` delivers `ucontext` without interrupting
    // restartable syscalls, and omitting `SA_NODEFER` masks nested `SIGPROF` on the same thread.
    let rc = unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = tidb_cpu_prof_signal_handler as *const () as usize;
        sa.sa_flags = libc::SA_SIGINFO | libc::SA_RESTART;
        libc::sigemptyset(&mut sa.sa_mask);
        libc::sigaction(libc::SIGPROF, &sa, ptr::null_mut())
    };
    if rc != 0 {
        return Err(SamplerError::SignalSetup(std::io::Error::last_os_error()));
    }
    Ok(())
}

// glue: uninstall SIGPROF handler (restore SIG_IGN)
fn ignore_signal_handler() {
    // SAFETY: Installing `SIG_IGN` for `SIGPROF` is async-signal-safe and ensures any queued
    // `SIGPROF` arriving during shutdown is discarded cleanly.
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = libc::SIG_IGN;
        libc::sigemptyset(&mut sa.sa_mask);
        let _ = libc::sigaction(libc::SIGPROF, &sa, ptr::null_mut());
    }
}

// glue: configure ITIMER_PROF interval (0 disables timer)
fn set_itimer_prof(interval_us: i64) -> Result<(), SamplerError> {
    let tv = libc::timeval {
        tv_sec: (interval_us / 1_000_000) as _,
        tv_usec: (interval_us % 1_000_000) as _,
    };
    let it = libc::itimerval {
        it_interval: tv,
        it_value: tv,
    };
    // SAFETY: `it` is a valid initialized `libc::itimerval` passed by const pointer.
    let rc = unsafe { libc::setitimer(libc::ITIMER_PROF, &it, ptr::null_mut()) };
    if rc != 0 {
        return Err(SamplerError::TimerSetup(std::io::Error::last_os_error()));
    }
    Ok(())
}

/// Active Unix `SIGPROF` CPU sampling session holding a bounded 1 MiB double-buffer.
///
/// Dropping this handle disarms `ITIMER_PROF`, restores `SIG_IGN`, waits for any in-flight
/// signal handler to exit, and frees the entire 1 MiB sample buffer immediately.
pub struct CpuSamplerSession {
    state_ptr: *mut SamplerState,
    frequency_hz: i32,
    prev_dropped_full: u64,
    prev_dropped_busy: u64,
}

// SAFETY: `CpuSamplerSession` owns `state_ptr` exclusively (enforced by `SESSION_ACTIVE`) and
// transfers ownership cleanly across threads; `SamplerState` is `Sync`.
unsafe impl Send for CpuSamplerSession {}

impl CpuSamplerSession {
    /// Starts a process-wide `SIGPROF` CPU profiling session at `frequency_hz` (1..=10,000 Hz)
    /// with a precomputed shared-library `blocklist`.
    // glue: start bounded 1 MiB double-buffered SIGPROF session
    pub fn start(frequency_hz: i32, blocklist: &[&str]) -> Result<Self, SamplerError> {
        Self::start_with_slot_words(frequency_hz, blocklist, BUFFER_WORDS_PER_SLOT)
    }

    // glue: internal constructor allowing unit tests to exercise small slot capacities
    fn start_with_slot_words(
        frequency_hz: i32,
        blocklist: &[&str],
        slot_words: usize,
    ) -> Result<Self, SamplerError> {
        if !(1..=MAX_FREQUENCY_HZ).contains(&frequency_hz) {
            return Err(SamplerError::InvalidFrequency(frequency_hz));
        }
        if SESSION_ACTIVE
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(SamplerError::AlreadyRunning);
        }

        // Trigger any one-time lazy initialization inside `backtrace` / `libgcc_s` on the caller
        // thread before arming `SIGPROF` (analogous to `pprof-rs`'s `trigger_lazy()`).
        backtrace::trace(|_| false);

        let blocklist_segments = collect_blocklist_segments(blocklist);
        let state = Box::new(SamplerState {
            buffers: [SampleSlot::new(slot_words), SampleSlot::new(slot_words)],
            active_idx: AtomicUsize::new(0),
            blocklist_segments,
            excluded_tid: AtomicU64::new(0),
            dropped_buffer_full: AtomicU64::new(0),
            dropped_unwind_busy: AtomicU64::new(0),
            observed_samples: AtomicU64::new(0),
        });
        let state_ptr = Box::into_raw(state);
        ACTIVE_STATE.store(state_ptr, Ordering::SeqCst);

        if let Err(err) = install_signal_handler() {
            cleanup_state(state_ptr);
            return Err(err);
        }

        let interval_us = (1_000_000i64 / i64::from(frequency_hz)).max(1);
        if let Err(err) = set_itimer_prof(interval_us) {
            ignore_signal_handler();
            cleanup_state(state_ptr);
            return Err(err);
        }

        Ok(Self {
            state_ptr,
            frequency_hz,
            prev_dropped_full: 0,
            prev_dropped_busy: 0,
        })
    }

    /// Swaps the active double-buffer slot and drains all samples collected since the previous
    /// call into `out` (clearing `out` first so callers reuse its allocation across rounds).
    // glue: lock-free double-buffer swap and sample drain (clearing map first)
    pub fn drain_round(&mut self, out: &mut HashMap<RawStackKey, u64>) -> DrainStats {
        out.clear();
        self.drain_into(out)
    }

    /// Swaps the active double-buffer slot and accumulates all samples collected since the
    /// previous drain into `out` without clearing existing entries.
    // glue: lock-free double-buffer swap and sample accumulation
    pub fn drain_into(&mut self, out: &mut HashMap<RawStackKey, u64>) -> DrainStats {
        // SAFETY: `self` exclusively owns `self.state_ptr` until `Drop`.
        let state = unsafe { &*self.state_ptr };

        // Flip active slot using `SeqCst` to complete the Dekker handshake with signal handlers:
        //   * Drainer: `active_idx.store(new_idx, SeqCst)` then `slot.writers.load(SeqCst)`.
        //   * Handler: `slot.writers.fetch_add(1, SeqCst)` then `active_idx.load(SeqCst)`.
        let old_idx = state.active_idx.load(Ordering::Relaxed);
        let new_idx = 1 - old_idx;
        state.active_idx.store(new_idx, Ordering::SeqCst);

        let slot = &state.buffers[old_idx];
        while slot.writers.load(Ordering::SeqCst) != 0 {
            std::hint::spin_loop();
        }

        // SAFETY: `old_idx` is inactive and `slot.writers == 0` under the `SeqCst` Dekker
        // handshake above, so no signal handler can read or write `slot` until a subsequent flip.
        let samples = unsafe { slot.drain_records(out) };

        let cur_full = state.dropped_buffer_full.load(Ordering::Relaxed);
        let cur_busy = state.dropped_unwind_busy.load(Ordering::Relaxed);
        let stats = DrainStats {
            samples,
            dropped_buffer_full: cur_full.saturating_sub(self.prev_dropped_full),
            dropped_unwind_busy: cur_busy.saturating_sub(self.prev_dropped_busy),
        };
        self.prev_dropped_full = cur_full;
        self.prev_dropped_busy = cur_busy;
        stats
    }

    #[cfg(test)]
    fn stop_and_drain_remaining(
        &mut self,
        out: &mut HashMap<RawStackKey, u64>,
    ) -> (DrainStats, u64) {
        let _ = set_itimer_prof(0);
        ignore_signal_handler();
        ACTIVE_STATE.store(ptr::null_mut(), Ordering::SeqCst);
        while IN_FLIGHT_SIGNALS.load(Ordering::SeqCst) != 0 {
            std::hint::spin_loop();
        }
        let s1 = self.drain_into(out);
        let s2 = self.drain_into(out);
        // SAFETY: `self` exclusively owns `self.state_ptr` until `Drop` and all signal handlers
        // have exited.
        let observed = unsafe { (*self.state_ptr).observed_samples.load(Ordering::Relaxed) };
        (
            DrainStats {
                samples: s1.samples + s2.samples,
                dropped_buffer_full: s1.dropped_buffer_full + s2.dropped_buffer_full,
                dropped_unwind_busy: s1.dropped_unwind_busy + s2.dropped_unwind_busy,
            },
            observed,
        )
    }

    /// Excludes the calling OS thread from sampling for the lifetime of this session (so the
    /// dedicated `cpu-profiler` thread's DWARF symbolization work does not pollute application
    /// CPU profiles).
    // glue: exclude profiler drainer/symbolizer thread from self-sampling
    pub fn exclude_current_thread(&self) {
        // SAFETY: `pthread_self()` returns the calling thread's identifier.
        let tid = unsafe { libc::pthread_self() } as usize as u64;
        // SAFETY: `self` exclusively owns `self.state_ptr` until `Drop`.
        unsafe {
            (*self.state_ptr).excluded_tid.store(tid, Ordering::Relaxed);
        }
    }

    /// Returns the configured sampling frequency in Hz.
    // glue: accessor for configured sampling frequency
    pub fn frequency_hz(&self) -> i32 {
        self.frequency_hz
    }

    /// Returns the total byte size of the two sample buffer slots (`~1 MiB` on 64-bit).
    // glue: accessor for allocated sample buffer size
    pub fn buffer_bytes(&self) -> usize {
        // SAFETY: `self` exclusively owns `self.state_ptr` until `Drop`.
        let state = unsafe { &*self.state_ptr };
        (state.buffers[0].words.len() + state.buffers[1].words.len()) * std::mem::size_of::<usize>()
    }
}

// glue: wait for in-flight signals and free SamplerState
fn cleanup_state(state_ptr: *mut SamplerState) {
    // Dekker `SeqCst` handshake with `tidb_cpu_prof_signal_handler`:
    //   * Shutdown: `ACTIVE_STATE.store(null, SeqCst)` then `IN_FLIGHT_SIGNALS.load(SeqCst)`.
    //   * Handler: `IN_FLIGHT_SIGNALS.fetch_add(1, SeqCst)` then `ACTIVE_STATE.load(SeqCst)`.
    ACTIVE_STATE.store(ptr::null_mut(), Ordering::SeqCst);
    while IN_FLIGHT_SIGNALS.load(Ordering::SeqCst) != 0 {
        std::hint::spin_loop();
    }
    // SAFETY: `ITIMER_PROF` is disarmed, `SIGPROF` is `SIG_IGN`, and under the `SeqCst` Dekker
    // handshake above no signal handler can dereference `state_ptr` once `IN_FLIGHT_SIGNALS == 0`
    // is observed after `ACTIVE_STATE = null`.
    unsafe {
        drop(Box::from_raw(state_ptr));
    }
    SESSION_ACTIVE.store(false, Ordering::Release);
}

impl Drop for CpuSamplerSession {
    // glue: disarm timer, ignore SIGPROF, drain in-flight handlers, and free buffer
    fn drop(&mut self) {
        let _ = set_itimer_prof(0);
        ignore_signal_handler();
        cleanup_state(self.state_ptr);
    }
}

/// Returns `true` on supported Linux/macOS targets.
// glue: platform capability query
pub fn is_supported_platform() -> bool {
    true
}

/// Symbolizes a single raw instruction pointer using `backtrace::resolve`.
// glue: symbolize a sampled PC address via backtrace-rs
pub fn resolve_ip(ip: usize) -> ResolvedFrame {
    let mut symbols = Vec::new();
    let mut is_signal_handler = false;

    backtrace::resolve(ip as *mut c_void, |sym| {
        let (name, system_name) = match sym.name() {
            Some(sn) => (
                format!("{sn:#}"),
                String::from_utf8_lossy(sn.as_bytes()).into_owned(),
            ),
            None => ("Unknown".to_owned(), "Unknown".to_owned()),
        };
        let filename = sym
            .filename()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|| "Unknown".to_owned());
        let lineno = sym.lineno().unwrap_or(0);
        if matches!(
            name.as_str(),
            "tidb_cpu_prof_signal_handler" | "_tidb_cpu_prof_signal_handler"
        ) || matches!(
            system_name.as_str(),
            "tidb_cpu_prof_signal_handler" | "_tidb_cpu_prof_signal_handler"
        ) {
            is_signal_handler = true;
        }
        symbols.push(ResolvedSymbol {
            name,
            system_name,
            filename,
            lineno,
        });
    });

    ResolvedFrame {
        symbols,
        is_signal_handler,
    }
}

/// Releases `backtrace-rs`'s global DWARF symbolization cache.
// glue: release global backtrace-rs symbol cache
pub fn clear_symbol_cache() {
    backtrace::clear_symbol_cache();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    /// Serializes tests that start a process-global `CpuSamplerSession`.
    static TEST_SESSION_LOCK: Mutex<()> = Mutex::new(());

    #[inline(never)]
    fn cpu_burn_helper(iters: u64) -> u64 {
        let mut acc = 0u64;
        for i in 0..iters {
            acc = acc.wrapping_mul(6364136223846793005).wrapping_add(i | 1);
            std::hint::black_box(acc);
        }
        acc
    }

    #[inline(never)]
    fn deep_cpu_burn_helper(depth: usize, iters: u64) -> u64 {
        if depth == 0 {
            return cpu_burn_helper(iters);
        }
        std::hint::black_box(deep_cpu_burn_helper(depth - 1, iters).wrapping_add(depth as u64))
    }

    #[cfg(target_os = "linux")]
    fn current_rss_bytes() -> Option<u64> {
        let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
        let resident_pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
        // SAFETY: `sysconf(_SC_PAGESIZE)` is a safe POSIX query.
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if page_size <= 0 {
            return None;
        }
        Some(resident_pages.saturating_mul(page_size as u64))
    }

    #[cfg(not(target_os = "linux"))]
    fn current_rss_bytes() -> Option<u64> {
        None
    }

    /// Waits with a bounded deadline for any late process-wide `SIGPROF` handler (queued on
    /// another thread in the test binary before `SIG_IGN` was installed) to exit, while failing
    /// deterministically if `IN_FLIGHT_SIGNALS` were ever leaked.
    fn assert_in_flight_signals_drain(timeout: Duration) {
        let deadline = Instant::now() + timeout;
        while IN_FLIGHT_SIGNALS.load(Ordering::SeqCst) != 0 {
            assert!(
                Instant::now() < deadline,
                "IN_FLIGHT_SIGNALS stuck at {} after all sessions dropped",
                IN_FLIGHT_SIGNALS.load(Ordering::SeqCst)
            );
            std::thread::yield_now();
        }
    }

    #[test]
    fn thread_name_or_id_formats_named_and_unnamed_threads() {
        let mut named = [0u8; MAX_THREAD_NAME];
        named[..6].copy_from_slice(b"worker");
        let key_named = RawStackKey {
            ips: vec![0x1000],
            thread_id: 42,
            thread_name: named,
            thread_name_len: 6,
        };
        assert_eq!(key_named.thread_name_or_id(), "worker");

        let key_unnamed = RawStackKey {
            ips: vec![0x1000],
            thread_id: 0x1234_5678,
            thread_name: [0u8; MAX_THREAD_NAME],
            thread_name_len: 0,
        };
        assert_eq!(
            key_unnamed.thread_name_or_id(),
            format!("ThreadId({})", 0x1234_5678u64)
        );
    }

    #[test]
    fn sampler_captures_samples_strips_handler_and_frees_on_drop() {
        let _lock = TEST_SESSION_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        assert!(is_supported_platform());

        // Invalid frequency rejected without leaking SESSION_ACTIVE.
        assert!(matches!(
            CpuSamplerSession::start(0, &[]),
            Err(SamplerError::InvalidFrequency(0))
        ));

        let mut session =
            CpuSamplerSession::start(100, &["libc", "libgcc", "pthread", "vdso"]).unwrap();
        assert_eq!(session.frequency_hz(), 100);
        assert_eq!(session.buffer_bytes(), 1024 * 1024);

        // Second concurrent session must fail with AlreadyRunning.
        assert!(matches!(
            CpuSamplerSession::start(100, &[]),
            Err(SamplerError::AlreadyRunning)
        ));

        // Burn CPU on 2 threads for ~350ms so SIGPROF fires across threads.
        let stop = Arc::new(AtomicBool::new(false));
        let stop_w = Arc::clone(&stop);
        let worker = std::thread::Builder::new()
            .name("cpu-burn-worker".to_owned())
            .spawn(move || {
                while !stop_w.load(Ordering::Relaxed) {
                    std::hint::black_box(cpu_burn_helper(200_000));
                }
            })
            .unwrap();

        let deadline = Instant::now() + Duration::from_millis(350);
        while Instant::now() < deadline {
            std::hint::black_box(cpu_burn_helper(200_000));
        }

        let mut raw = HashMap::new();
        let stats1 = session.drain_round(&mut raw);
        assert!(
            stats1.samples > 0,
            "expected > 0 CPU samples during busy burn, got {stats1:?}"
        );
        assert!(
            !raw.is_empty(),
            "expected non-empty aggregated stacks, got 0"
        );

        // Verify symbolization resolves our burn helper and detects the signal handler frame.
        let mut saw_burn = false;
        let mut saw_worker_name = false;
        for key in raw.keys() {
            if key.thread_name_or_id().contains("cpu-burn") {
                saw_worker_name = true;
            }
            for &ip in &key.ips {
                let frame = resolve_ip(ip);
                if frame
                    .symbols
                    .iter()
                    .any(|s| s.name.contains("cpu_burn_helper"))
                {
                    saw_burn = true;
                }
            }
        }
        assert!(saw_burn, "expected cpu_burn_helper in symbolized samples");
        assert!(
            saw_worker_name,
            "expected worker thread name in captured samples"
        );

        // Drain a second round without restarting the session (reusing the same double-buffer).
        let deadline2 = Instant::now() + Duration::from_millis(200);
        while Instant::now() < deadline2 {
            std::hint::black_box(cpu_burn_helper(200_000));
        }
        let stats2 = session.drain_round(&mut raw);
        assert!(
            stats2.samples > 0,
            "expected second round on reused session to capture samples"
        );

        stop.store(true, Ordering::Relaxed);
        worker.join().unwrap();

        // Drop session and verify global state is completely cleared so a fresh session can start.
        drop(session);
        clear_symbol_cache();
        assert!(ACTIVE_STATE.load(Ordering::SeqCst).is_null());
        assert_in_flight_signals_drain(Duration::from_secs(5));
        assert!(!SESSION_ACTIVE.load(Ordering::Acquire));

        let restarted = CpuSamplerSession::start(100, &["libc", "libgcc", "pthread", "vdso"]);
        assert!(restarted.is_ok(), "restart after drop must succeed");
        drop(restarted);
    }

    #[test]
    fn buffer_overflow_drops_cleanly_without_blocking_or_corrupting_records() {
        let _lock = TEST_SESSION_LOCK.lock().unwrap_or_else(|e| e.into_inner());

        // Part 1: Deterministic slot-boundary test calling the shared production `try_append`
        // and `drain_records` helpers directly.
        let slot = SampleSlot::new(16); // fits two 8-word records (4 header + 4 IPs), 3rd drops
        let mut name = [0u8; MAX_THREAD_NAME];
        name[..2].copy_from_slice(b"t1");
        let ips1 = [0x1000usize, 0x1001, 0x1002, 0x1003];
        let ips2 = [0x2000usize, 0x2001, 0x2002, 0x2003];
        let ips3 = [0x3000usize, 0x3001, 0x3002, 0x3003];
        // SAFETY: Single-threaded unit test exclusively owns `slot`.
        unsafe {
            assert!(slot.try_append(1, &name, 2, &ips1));
            assert!(slot.try_append(2, &name, 2, &ips2));
            assert!(
                !slot.try_append(3, &name, 2, &ips3),
                "3rd record must drop cleanly when slot is full"
            );
        }
        assert_eq!(slot.write_pos.load(Ordering::Acquire), 16);

        let mut drained = HashMap::new();
        // SAFETY: Single-threaded unit test exclusively owns `slot`.
        let count = unsafe { slot.drain_records(&mut drained) };
        assert_eq!(count, 2);
        assert_eq!(slot.write_pos.load(Ordering::Acquire), 0);
        assert_eq!(drained.len(), 2);
        assert!(
            drained
                .keys()
                .any(|k| k.thread_id == 1 && k.ips == ips1 && k.thread_name_or_id() == "t1")
        );
        assert!(
            drained
                .keys()
                .any(|k| k.thread_id == 2 && k.ips == ips2 && k.thread_name_or_id() == "t1")
        );

        // Part 2: Live SIGPROF capacity test with a tiny slot (128 words ~= 2-4 real stacks)
        // confirming that `dropped_buffer_full` is reported and kept + dropped == observed.
        let mut session = CpuSamplerSession::start_with_slot_words(
            1_000,
            &["libc", "libgcc", "pthread", "vdso"],
            128,
        )
        .unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let mut workers = Vec::new();
        for idx in 0..2 {
            let stop_w = Arc::clone(&stop);
            workers.push(
                std::thread::Builder::new()
                    .name(format!("cap-burn-{idx}"))
                    .spawn(move || {
                        while !stop_w.load(Ordering::Relaxed) {
                            std::hint::black_box(cpu_burn_helper(100_000));
                        }
                    })
                    .unwrap(),
            );
        }

        let deadline = Instant::now() + Duration::from_millis(200);
        while Instant::now() < deadline {
            std::hint::black_box(cpu_burn_helper(100_000));
        }

        stop.store(true, Ordering::Relaxed);
        for w in workers {
            w.join().unwrap();
        }

        let mut raw = HashMap::new();
        let (stats, observed) = session.stop_and_drain_remaining(&mut raw);
        drop(session);

        assert!(stats.samples > 0, "expected kept samples, got {stats:?}");
        assert!(
            stats.dropped_buffer_full > 0,
            "expected dropped_buffer_full > 0 on 128-word slot at 1000 Hz, got {stats:?}"
        );
        assert_eq!(
            stats.samples + stats.dropped_buffer_full + stats.dropped_unwind_busy,
            observed,
            "kept + dropped must equal observed samples"
        );
    }

    #[test]
    fn start_stop_stress_1000_cycles_under_load() {
        let _lock = TEST_SESSION_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        const CYCLES: usize = 1_000;
        const BURNERS: usize = 4;

        let stop = Arc::new(AtomicBool::new(false));
        let mut workers = Vec::with_capacity(BURNERS);
        for idx in 0..BURNERS {
            let stop_w = Arc::clone(&stop);
            workers.push(
                std::thread::Builder::new()
                    .name(format!("stress-burn-{idx}"))
                    .spawn(move || {
                        while !stop_w.load(Ordering::Relaxed) {
                            std::hint::black_box(cpu_burn_helper(50_000));
                        }
                    })
                    .unwrap(),
            );
        }

        // Warm up one session so baseline RSS includes any one-time libc/backtrace allocations.
        {
            let warmup =
                CpuSamplerSession::start(10_000, &["libc", "libgcc", "pthread", "vdso"]).unwrap();
            #[expect(
                clippy::disallowed_methods,
                reason = "synchronous unit test without tokio runtime"
            )]
            std::thread::sleep(Duration::from_millis(5));
            drop(warmup);
        }
        let baseline_rss = current_rss_bytes();

        let mut raw = HashMap::new();
        let mut total_samples = 0u64;
        for cycle in 0..CYCLES {
            let mut session =
                CpuSamplerSession::start(10_000, &["libc", "libgcc", "pthread", "vdso"])
                    .unwrap_or_else(|err| panic!("cycle {cycle}: unexpected start error: {err}"));

            // Give ITIMER_PROF a brief window to deliver signals to the burner threads across
            // start/drain/drop transitions.
            std::hint::black_box(cpu_burn_helper(20_000));
            let stats = session.drain_round(&mut raw);
            total_samples = total_samples.saturating_add(stats.samples);
            drop(session);

            assert!(
                ACTIVE_STATE.load(Ordering::SeqCst).is_null(),
                "cycle {cycle}: ACTIVE_STATE must be null after drop"
            );
            assert!(
                !SESSION_ACTIVE.load(Ordering::Acquire),
                "cycle {cycle}: SESSION_ACTIVE must be false after drop"
            );
            // Note: `IN_FLIGHT_SIGNALS` may transiently be non-zero right after `drop(session)`
            // if a burner thread received a queued `SIGPROF` before `SIG_IGN` was installed and
            // entered the handler only after `drop()` returned (where it sees `ACTIVE_STATE == null`
            // and exits immediately — the exact window made safe by the R1 `SeqCst` handshake).
        }

        stop.store(true, Ordering::Relaxed);
        for w in workers {
            w.join().unwrap();
        }
        assert_in_flight_signals_drain(Duration::from_secs(5));
        clear_symbol_cache();
        drop(raw);

        assert!(
            total_samples > 0,
            "expected SIGPROF samples to fire during {CYCLES} stress cycles"
        );
        if let (Some(before), Some(after)) = (baseline_rss, current_rss_bytes()) {
            let growth = after.saturating_sub(before);
            // 1,000 cycles allocate 1 GiB cumulatively; returning to baseline proves each 1 MiB
            // buffer is freed cleanly on Drop rather than leaked.
            assert!(
                growth < 32 * 1024 * 1024,
                "unexpected RSS growth after {CYCLES} start/stop cycles: before={before} after={after} growth={growth}"
            );
        }
    }

    #[test]
    fn high_hz_concurrent_drain_matches_observed_samples() {
        let _lock = TEST_SESSION_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        const BURNERS: usize = 4;
        const ROUNDS: usize = 40;

        let stop = Arc::new(AtomicBool::new(false));
        let mut workers = Vec::with_capacity(BURNERS);
        for idx in 0..BURNERS {
            let stop_w = Arc::clone(&stop);
            workers.push(
                std::thread::Builder::new()
                    .name(format!("drain-burn-{idx}"))
                    .spawn(move || {
                        while !stop_w.load(Ordering::Relaxed) {
                            std::hint::black_box(cpu_burn_helper(50_000));
                        }
                    })
                    .unwrap(),
            );
        }

        let mut session =
            CpuSamplerSession::start(1_000, &["libc", "libgcc", "pthread", "vdso"]).unwrap();
        session.exclude_current_thread();

        let mut acc = HashMap::new();
        let mut total_samples = 0u64;
        let mut total_dropped_full = 0u64;
        let mut total_dropped_busy = 0u64;

        for _ in 0..ROUNDS {
            #[expect(
                clippy::disallowed_methods,
                reason = "synchronous unit test without tokio runtime"
            )]
            std::thread::sleep(Duration::from_millis(10));
            let stats = session.drain_into(&mut acc);
            total_samples += stats.samples;
            total_dropped_full += stats.dropped_buffer_full;
            total_dropped_busy += stats.dropped_unwind_busy;
        }

        stop.store(true, Ordering::Relaxed);
        for w in workers {
            w.join().unwrap();
        }

        let (tail, observed) = session.stop_and_drain_remaining(&mut acc);
        total_samples += tail.samples;
        total_dropped_full += tail.dropped_buffer_full;
        total_dropped_busy += tail.dropped_unwind_busy;
        drop(session);

        assert!(
            total_samples > 0,
            "expected samples across {ROUNDS} high-Hz drain rounds"
        );

        let mut sum_counts = 0u64;
        for (key, &count) in &acc {
            assert!(count > 0);
            assert!(
                (1..=MAX_DEPTH).contains(&key.ips.len()),
                "invalid stack depth {}",
                key.ips.len()
            );
            assert!(
                key.ips.iter().all(|&ip| ip != 0),
                "unexpected zero IP in drained record"
            );
            assert!(
                usize::from(key.thread_name_len) <= MAX_THREAD_NAME,
                "invalid thread_name_len {}",
                key.thread_name_len
            );
            assert_ne!(key.thread_id, 0, "unexpected zero thread_id");
            sum_counts += count;
        }
        assert_eq!(
            sum_counts, total_samples,
            "accumulated map counts must equal sum of drained sample counts"
        );
        assert_eq!(
            total_samples + total_dropped_full + total_dropped_busy,
            observed,
            "kept ({total_samples}) + dropped_full ({total_dropped_full}) + dropped_busy ({total_dropped_busy}) must exactly equal observed ({observed}); mismatch indicates double-counting or silent loss"
        );
    }

    #[test]
    fn ten_deep_burners_with_100ms_drain_have_zero_buffer_full_drops() {
        let _lock = TEST_SESSION_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        const BURNERS: usize = 10;
        const STACK_DEPTH: usize = 70;

        let stop = Arc::new(AtomicBool::new(false));
        let mut workers = Vec::with_capacity(BURNERS);
        for idx in 0..BURNERS {
            let stop_w = Arc::clone(&stop);
            workers.push(
                std::thread::Builder::new()
                    .name(format!("deep-burn-{idx}"))
                    .spawn(move || {
                        while !stop_w.load(Ordering::Relaxed) {
                            std::hint::black_box(deep_cpu_burn_helper(STACK_DEPTH, 100_000));
                        }
                    })
                    .unwrap(),
            );
        }

        let mut session =
            CpuSamplerSession::start(100, &["libc", "libgcc", "pthread", "vdso"]).unwrap();
        session.exclude_current_thread();

        let mut acc = HashMap::new();
        let mut kept = 0u64;
        let mut dropped_full = 0u64;
        let mut dropped_busy = 0u64;
        for _ in 0..10 {
            #[expect(
                clippy::disallowed_methods,
                reason = "synchronous unit test without tokio runtime"
            )]
            std::thread::sleep(Duration::from_millis(100));
            let stats = session.drain_into(&mut acc);
            kept += stats.samples;
            dropped_full += stats.dropped_buffer_full;
            dropped_busy += stats.dropped_unwind_busy;
        }

        stop.store(true, Ordering::Relaxed);
        for w in workers {
            w.join().unwrap();
        }
        let (tail, observed) = session.stop_and_drain_remaining(&mut acc);
        kept += tail.samples;
        dropped_full += tail.dropped_buffer_full;
        dropped_busy += tail.dropped_unwind_busy;
        drop(session);

        eprintln!(
            "10-thread deep-stack 100ms drain (1s @ 100Hz): kept={kept} dropped_full={dropped_full} dropped_busy={dropped_busy} observed={observed}"
        );
        assert!(kept > 0, "expected samples from 10 deep burner threads");
        assert_eq!(
            dropped_full, 0,
            "100ms drain on 1 MiB double-buffer must sustain 10 deep burner threads with 0 buffer-full drops"
        );
        assert_eq!(kept + dropped_full + dropped_busy, observed);
    }
}
