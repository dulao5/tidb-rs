//! go-file: pkg/util/memory/memstats.go
//!
//! Go reads `runtime.ReadMemStats`; Rust has no Go runtime. The heap statistics come from
//! jemalloc, the global allocator of tidb-server (A1 3.2: `servermemorylimit` reads jemalloc
//! statistics, the same source TiKV uses; L3). Only the fields TiDB reads are kept:
//!
//! | Go `runtime.MemStats` | jemalloc | Meaning |
//! |---|---|---|
//! | `HeapAlloc` | `stats.allocated` | bytes in live allocations |
//! | `HeapInuse` | `stats.allocated` | live allocated heap bytes (drops immediately on free, unlike `resident`/`active` retained pages) |
//! | `HeapSys` | `stats.mapped` | bytes mapped from the OS for the heap |
//! | `Sys` | `stats.resident` | resident bytes of the allocator |
//!
//! The `ReadMemStats` failpoint is not ported.

// Package-level names keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use arc_swap::ArcSwapOption;

/// The interval at which the global heap statistics are refreshed (Go `ReadMemInterval`).
pub const ReadMemInterval: Duration = Duration::from_millis(300);

/// The subset of Go `runtime.MemStats` TiDB reads (see the module docs for the sources).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MemStats {
    /// Go `HeapAlloc`.
    pub heap_alloc: u64,
    /// Go `HeapInuse`.
    pub heap_inuse: u64,
    /// Go `HeapSys`.
    pub heap_sys: u64,
    /// Go `Sys`.
    pub sys: u64,
}

/// Go `globalMstats`.
#[derive(Debug)]
struct GlobalMstats {
    ts: Instant,
    m: MemStats,
}

static stats: ArcSwapOption<GlobalMstats> = ArcSwapOption::const_empty();

/// The cached heap statistics, refreshed when older than [`ReadMemInterval`] (300ms) or
/// never read (Go `ReadMemStats` + domain `ReadMemInterval` cadence).
// go: ReadMemStats L1
pub fn read_mem_stats() -> MemStats {
    match stats.load().as_ref() {
        Some(s) if s.ts.elapsed() < ReadMemInterval => s.m,
        _ => force_read_mem_stats(),
    }
}

/// Reads the heap statistics now and caches them (Go `ForceReadMemStats`).
// go: ForceReadMemStats L2 (runtime.ReadMemStats → jemalloc stats, A1 3.2)
pub fn force_read_mem_stats() -> MemStats {
    let m = jemalloc_stats();
    stats.store(Some(Arc::new(GlobalMstats {
        ts: Instant::now(),
        m,
    })));
    m
}

// glue: jemalloc statistics (refreshing the epoch first, as jemalloc requires)
fn jemalloc_stats() -> MemStats {
    use tikv_jemalloc_ctl::epoch;
    use tikv_jemalloc_ctl::stats as js;
    let _ = epoch::advance();
    let read = |r: tikv_jemalloc_ctl::Result<usize>| r.map(|v| v as u64).unwrap_or(0);
    let allocated = read(js::allocated::read());
    MemStats {
        heap_alloc: allocated,
        heap_inuse: allocated,
        heap_sys: read(js::mapped::read()),
        sys: read(js::resident::read()),
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "unit tests: blocking waits on the test thread are fine"
)]
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_mem_stats_refreshes_after_read_mem_interval() {
        let _ = force_read_mem_stats();
        let ts1 = stats.load().as_ref().expect("cached").ts;
        let _ = read_mem_stats();
        let ts2 = stats.load().as_ref().expect("cached").ts;
        assert_eq!(ts1, ts2, "must reuse cached stats within 300ms TTL");

        std::thread::sleep(ReadMemInterval + Duration::from_millis(25));
        let _ = read_mem_stats();
        let ts3 = stats.load().as_ref().expect("cached").ts;
        assert!(
            ts3 > ts1,
            "read_mem_stats must refresh after ReadMemInterval (300ms)"
        );
    }
}
