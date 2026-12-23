//! Isolated async-signal-safe Unix `SIGPROF` CPU sampler with a bounded 1 MiB double-buffer
//! (`tidb-rs#1472`, `rs-native-opt` — no Go v8.5.8 counterpart).
//!
//! Kept in a dedicated zero-internal-dependency crate (analogous to `tidb-prof-conf`) so
//! `tidb-server` keeps `#![deny(unsafe_code)]` with zero exceptions while all POSIX signal /
//! timer / `ucontext` / `backtrace::trace_unsynchronized` FFI lives here behind documented
//! `// SAFETY:` invariants.
//!
//! Design (modeled on Go's `runtime/profbuf.go` ~1 MiB sample buffer):
//! * Zero idle heap overhead: buffers are allocated only while a [`CpuSamplerSession`] is
//!   active and freed immediately on `Drop` after disabling `ITIMER_PROF`, restoring `SIG_IGN`,
//!   and waiting for any in-flight signal handler to exit.
//! * Bounded active memory: two 512 KiB slots (`2 * 65,536` `usize` words = 1 MiB on 64-bit)
//!   store variable-length `[header, tid, name[16], ip_0..ip_{depth-1}]` records.
//! * Zero per-round reallocation: [`CpuSamplerSession::drain_round`] flips the active slot in
//!   place without restarting `ITIMER_PROF`, walking `dl_iterate_phdr`, or reallocating buffers.
//! * Strict async-signal safety: the `SIGPROF` handler performs no heap allocation, no blocking
//!   locks, and no logging; concurrent signals use a non-blocking atomic try-guard, and full
//!   buffers drop samples while incrementing an atomic counter.

use std::fmt;

/// Maximum stack depth captured per `SIGPROF` sample (matches `pprof-rs` default `MAX_DEPTH`).
pub const MAX_DEPTH: usize = 128;

/// Maximum thread name bytes stored per sample (matches Linux `TASK_COMM_LEN` / `pprof-rs`).
pub const MAX_THREAD_NAME: usize = 16;

/// Number of `usize` words per double-buffer slot (`2 * 65,536 * 8 = 1 MiB` on 64-bit).
pub const BUFFER_WORDS_PER_SLOT: usize = 1 << 16;

/// Errors returned when starting a [`CpuSamplerSession`].
#[derive(Debug)]
pub enum SamplerError {
    /// Sampling frequency must be in `1..=10_000` Hz.
    InvalidFrequency(i32),
    /// Another [`CpuSamplerSession`] is already active in this process.
    AlreadyRunning,
    /// Current OS/architecture does not support `SIGPROF` + `ITIMER_PROF` sampling.
    UnsupportedPlatform,
    /// Installing the `SIGPROF` signal handler failed.
    SignalSetup(std::io::Error),
    /// Arming `ITIMER_PROF` failed.
    TimerSetup(std::io::Error),
}

impl fmt::Display for SamplerError {
    // glue: Display impl for SamplerError
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFrequency(hz) => {
                write!(
                    f,
                    "invalid cpu profile frequency {hz} Hz (must be 1..=10000)"
                )
            }
            Self::AlreadyRunning => write!(f, "cpu profiler session is already running"),
            Self::UnsupportedPlatform => {
                write!(f, "cpu profiling is not supported on this platform")
            }
            Self::SignalSetup(err) => write!(f, "failed to install SIGPROF handler: {err}"),
            Self::TimerSetup(err) => write!(f, "failed to arm ITIMER_PROF: {err}"),
        }
    }
}

impl std::error::Error for SamplerError {}

/// Unsymbolized stack key aggregated per drain round.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RawStackKey {
    /// Raw instruction pointers from innermost (leaf) to outermost (root) frame.
    pub ips: Vec<usize>,
    /// Platform thread identifier (`pthread_self()`).
    pub thread_id: u64,
    /// Raw UTF-8/ASCII thread name bytes (valid prefix `0..thread_name_len`).
    pub thread_name: [u8; MAX_THREAD_NAME],
    /// Valid byte length in `thread_name` (`<= MAX_THREAD_NAME`).
    pub thread_name_len: u8,
}

impl RawStackKey {
    /// Returns the thread name if non-empty, otherwise `ThreadId(<tid>)` (matching `pprof-rs`).
    // glue: thread label formatting helper
    pub fn thread_name_or_id(&self) -> String {
        let len = usize::from(self.thread_name_len).min(MAX_THREAD_NAME);
        if len > 0 {
            String::from_utf8_lossy(&self.thread_name[..len]).into_owned()
        } else {
            format!("ThreadId({})", self.thread_id)
        }
    }
}

/// Statistics returned by [`CpuSamplerSession::drain_round`] and [`CpuSamplerSession::drain_into`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DrainStats {
    /// Total samples drained from the ring buffer during this drain.
    pub samples: u64,
    /// Samples dropped since the previous drain because the active buffer slot was full.
    pub dropped_buffer_full: u64,
    /// Samples skipped since the previous drain because another thread was mid-unwind.
    pub dropped_unwind_busy: u64,
}

impl DrainStats {
    /// Total samples dropped during this drain (full buffer + unwind busy).
    // glue: helper summing dropped sample counters
    pub fn total_dropped(&self) -> u64 {
        self.dropped_buffer_full
            .saturating_add(self.dropped_unwind_busy)
    }
}

/// One symbolized frame entry (an IP may expand to multiple inlined frames).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedSymbol {
    /// Demangled function name (without Rust hash suffix).
    pub name: String,
    /// Raw mangled/system symbol name.
    pub system_name: String,
    /// Source file path, or `"Unknown"` if debug info is unavailable.
    pub filename: String,
    /// 1-based source line number, or `0` if unavailable.
    pub lineno: u32,
}

/// Cached symbolization result for a single raw instruction pointer.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResolvedFrame {
    /// Inlined symbols from innermost to outermost at this IP.
    pub symbols: Vec<ResolvedSymbol>,
    /// True if this IP belongs to this crate's `SIGPROF` signal handler.
    pub is_signal_handler: bool,
}

#[cfg(all(
    unix,
    any(
        all(
            target_os = "linux",
            any(
                target_arch = "x86_64",
                target_arch = "aarch64",
                target_arch = "riscv64",
                target_arch = "loongarch64"
            )
        ),
        all(
            target_os = "macos",
            any(target_arch = "x86_64", target_arch = "aarch64")
        )
    )
))]
mod unix;

#[cfg(all(
    unix,
    any(
        all(
            target_os = "linux",
            any(
                target_arch = "x86_64",
                target_arch = "aarch64",
                target_arch = "riscv64",
                target_arch = "loongarch64"
            )
        ),
        all(
            target_os = "macos",
            any(target_arch = "x86_64", target_arch = "aarch64")
        )
    )
))]
pub use unix::{CpuSamplerSession, clear_symbol_cache, is_supported_platform, resolve_ip};

#[cfg(not(all(
    unix,
    any(
        all(
            target_os = "linux",
            any(
                target_arch = "x86_64",
                target_arch = "aarch64",
                target_arch = "riscv64",
                target_arch = "loongarch64"
            )
        ),
        all(
            target_os = "macos",
            any(target_arch = "x86_64", target_arch = "aarch64")
        )
    )
)))]
mod unsupported {
    use std::collections::HashMap;

    use super::*;

    /// Stub session handle on unsupported platforms.
    pub struct CpuSamplerSession;

    impl CpuSamplerSession {
        /// Always returns [`SamplerError::UnsupportedPlatform`].
        // glue: unsupported platform fallback
        pub fn start(_frequency_hz: i32, _blocklist: &[&str]) -> Result<Self, SamplerError> {
            Err(SamplerError::UnsupportedPlatform)
        }

        /// Unreachable on unsupported platforms.
        // glue: unsupported platform fallback
        pub fn drain_round(&mut self, _out: &mut HashMap<RawStackKey, u64>) -> DrainStats {
            DrainStats::default()
        }

        /// Unreachable on unsupported platforms.
        // glue: unsupported platform fallback
        pub fn drain_into(&mut self, _out: &mut HashMap<RawStackKey, u64>) -> DrainStats {
            DrainStats::default()
        }

        /// Unreachable on unsupported platforms.
        // glue: unsupported platform fallback
        pub fn exclude_current_thread(&self) {}

        /// Unreachable on unsupported platforms.
        // glue: unsupported platform fallback
        pub fn frequency_hz(&self) -> i32 {
            0
        }

        /// Unreachable on unsupported platforms.
        // glue: unsupported platform fallback
        pub fn buffer_bytes(&self) -> usize {
            0
        }
    }

    /// Returns `false` on unsupported platforms.
    // glue: unsupported platform fallback
    pub fn is_supported_platform() -> bool {
        false
    }

    /// Returns an empty [`ResolvedFrame`] on unsupported platforms.
    // glue: unsupported platform fallback
    pub fn resolve_ip(_ip: usize) -> ResolvedFrame {
        ResolvedFrame::default()
    }

    /// No-op on unsupported platforms.
    // glue: unsupported platform fallback
    pub fn clear_symbol_cache() {}
}

#[cfg(not(all(
    unix,
    any(
        all(
            target_os = "linux",
            any(
                target_arch = "x86_64",
                target_arch = "aarch64",
                target_arch = "riscv64",
                target_arch = "loongarch64"
            )
        ),
        all(
            target_os = "macos",
            any(target_arch = "x86_64", target_arch = "aarch64")
        )
    )
)))]
pub use unsupported::{CpuSamplerSession, clear_symbol_cache, is_supported_platform, resolve_ip};
