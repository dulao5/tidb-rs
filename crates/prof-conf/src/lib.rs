//! Isolated `_rjem_malloc_conf` export for `tikv-jemallocator`: heap profiling (`D03.2` S4a) and
//! the return of free memory to the operating system.
//!
//! Kept in a dedicated zero-dependency crate so `tidb-server` (`#![deny(unsafe_code)]`) and
//! `tidb-server-bin` (`#![forbid(unsafe_code)]`) retain their strict lints without exceptions.
//!
//! Default configuration enables jemalloc profiling (`prof:true,prof_active:true,lg_prof_sample:21`,
//! i.e. one sample per 2 MiB on average; 512 KiB, as in Go, costs about 2% of the CPU of short
//! queries because every sample walks the stack). Operators can disable it at runtime without rebuilding
//! via `_RJEM_MALLOC_CONF=prof:false` (or `_RJEM_MALLOC_CONF=prof_active:false`), in which case
//! `/debug/pprof/heap` returns HTTP `501 Not Implemented` + `X-Go-Pprof: 1`.
//!
//! `background_thread:true` gives free pages back about 10 seconds after they were freed (jemalloc's
//! default decay time), as Go's background scavenger does. Without it an arena does so only while
//! its own threads allocate: after large queries most arenas are idle, and the process kept their
//! memory (`tests/idle_memory.rs`).

#[cfg(target_os = "linux")]
#[used]
#[unsafe(export_name = "_rjem_malloc_conf")]
pub static MALLOC_CONF: &[u8] =
    b"prof:true,prof_active:true,lg_prof_sample:21,background_thread:true\0";

/// Explicitly called from `crates/server-bin/src/main.rs` so `rustc`/`lld` never drops this crate
/// or strips `_rjem_malloc_conf` during linking.
// glue: linker retention anchor for _rjem_malloc_conf
pub fn ensure_linked() {
    #[cfg(target_os = "linux")]
    {
        let _ = std::hint::black_box(&MALLOC_CONF);
    }
}
