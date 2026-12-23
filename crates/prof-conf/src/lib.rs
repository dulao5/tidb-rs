//! Isolated `_rjem_malloc_conf` export for `tikv-jemallocator` heap profiling (`D03.2` S4a).
//!
//! Kept in a dedicated zero-dependency crate so `tidb-server` (`#![deny(unsafe_code)]`) and
//! `poc-server` (`#![forbid(unsafe_code)]`) retain their strict lints without exceptions.
//!
//! Default configuration enables jemalloc profiling (`prof:true,prof_active:true,lg_prof_sample:19`,
//! i.e. 512 KiB average sampling interval). Operators can disable it at runtime without rebuilding
//! via `_RJEM_MALLOC_CONF=prof:false` (or `_RJEM_MALLOC_CONF=prof_active:false`), in which case
//! `/debug/pprof/heap` returns HTTP `501 Not Implemented` + `X-Go-Pprof: 1`.

#[cfg(target_os = "linux")]
#[used]
#[unsafe(export_name = "_rjem_malloc_conf")]
pub static MALLOC_CONF: &[u8] = b"prof:true,prof_active:true,lg_prof_sample:19\0";

/// Explicitly called from `crates/poc/server/src/main.rs` so `rustc`/`lld` never drops this crate
/// or strips `_rjem_malloc_conf` during linking.
// glue: linker retention anchor for _rjem_malloc_conf
pub fn ensure_linked() {
    #[cfg(target_os = "linux")]
    {
        let _ = std::hint::black_box(&MALLOC_CONF);
    }
}
