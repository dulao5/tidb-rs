//! go-dep-file: go.uber.org/zap@v1.27.1 zapcore/sampler.go
//!
//! The sampling core of zap (`zapcore.NewSamplerWithOptions`): per level and message, the
//! first `first` entries of each `tick` are written, then every `thereafter`-th (none when
//! `thereafter` is 0). TiDB's `logutil.SampleLoggerFactory` wraps the background logger with
//! it. The core is not wrapped here: [`Sampler::check`] says whether an entry is written, and
//! the logger that owns the sampler writes it (`crate::logger::ContextLogger`).

// Go names for the package-level values (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use tidb_base::gostd::time::Duration;
use tidb_base::structured_log::LogLevel;

/// zapcore's `_maxLevel - _minLevel + 1` (Debug through Fatal).
const _numLevels: usize = 7;
const _countersPerLevel: usize = 4096;

#[derive(Debug, Default)]
struct Counter {
    reset_at: AtomicI64,
    counter: AtomicU64,
}

/// `counters`: one counter per level and message hash.
#[derive(Debug)]
struct Counters(Box<[Counter]>);

// go-dep: go.uber.org/zap/zapcore.newCounters L1
fn new_counters() -> Counters {
    Counters(
        (0..(_numLevels * _countersPerLevel))
            .map(|_| Counter::default())
            .collect(),
    )
}

impl Counters {
    // go-dep: go.uber.org/zap/zapcore.counters.get L1 (the level index is the LogLevel's, Debug = 0 as zap's lvl - _minLevel)
    fn get(&self, lvl: LogLevel, key: &str) -> &Counter {
        let i = lvl as usize;
        let j = fnv32a(key) as usize % _countersPerLevel;
        &self.0[i * _countersPerLevel + j]
    }
}

/// fnv32a, adapted from "hash/fnv", but without a []byte(string) alloc
// go-dep: go.uber.org/zap/zapcore.fnv32a L1
fn fnv32a(s: &str) -> u32 {
    const offset32: u32 = 2166136261;
    const prime32: u32 = 16777619;
    let mut hash = offset32;
    for &b in s.as_bytes() {
        hash ^= u32::from(b);
        hash = hash.wrapping_mul(prime32);
    }
    hash
}

impl Counter {
    // go-dep: go.uber.org/zap/zapcore.counter.IncCheckReset L1 (t is the entry time in Unix nanoseconds)
    fn inc_check_reset(&self, tn: i64, tick: Duration) -> u64 {
        let reset_after = self.reset_at.load(Ordering::SeqCst);
        if reset_after > tn {
            return self.counter.fetch_add(1, Ordering::SeqCst) + 1;
        }

        self.counter.store(1, Ordering::SeqCst);

        let new_reset_after = tn.wrapping_add(tick);
        if self
            .reset_at
            .compare_exchange(
                reset_after,
                new_reset_after,
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_err()
        {
            // We raced with another goroutine trying to reset, and it also reset
            // the counter to 1, so we need to reincrement the counter.
            return self.counter.fetch_add(1, Ordering::SeqCst) + 1;
        }

        1
    }
}

/// The sampler of a sampled logger (zapcore's `sampler` without the wrapped core and the
/// hook, which TiDB does not set).
#[derive(Debug)]
pub struct Sampler {
    counts: Counters,
    tick: Duration,
    first: u64,
    thereafter: u64,
}

/// NewSamplerWithOptions creates a Core that samples incoming entries, which
/// caps the CPU and I/O load of logging while attempting to preserve a
/// representative subset of your logs.
///
/// Zap samples by logging the first N entries with a given level and message
/// each tick. If more Entries with the same level and message are seen during
/// the same interval, every Mth message is logged and the rest are dropped.
// go-dep: go.uber.org/zap/zapcore.NewSamplerWithOptions L2 (no core and no options: the owning logger writes the entries check lets through)
pub fn new_sampler_with_options(tick: Duration, first: i64, thereafter: i64) -> Sampler {
    Sampler {
        counts: new_counters(),
        tick,
        first: first as u64,
        thereafter: thereafter as u64,
    }
}

impl Sampler {
    /// Whether an entry of `level` and `msg` at `tn` (Unix nanoseconds) is written. The caller
    /// checks first that the level is enabled (`s.Enabled(ent.Level)`).
    // go-dep: go.uber.org/zap/zapcore.sampler.Check L2 (returns the decision instead of adding the core to the checked entry)
    pub fn check(&self, level: LogLevel, msg: &str, tn: i64) -> bool {
        // `ent.Level >= _minLevel && ent.Level <= _maxLevel`: every LogLevel.
        let counter = self.counts.get(level, msg);
        let n = counter.inc_check_reset(tn, self.tick);
        if n > self.first
            && (self.thereafter == 0 || !(n - self.first).is_multiple_of(self.thereafter))
        {
            return false;
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: Duration = 60_000_000_000;

    /// `TestSampler`-like: the first entry of a tick is written, the rest of the tick
    /// dropped (thereafter 0), the next tick writes again; levels and messages count apart.
    #[test]
    fn sampler_writes_first_per_tick() {
        let s = new_sampler_with_options(MINUTE, 1, 0);
        let t0 = 1_000_000_000;
        assert!(s.check(LogLevel::Info, "a", t0));
        assert!(!s.check(LogLevel::Info, "a", t0 + 1));
        assert!(!s.check(LogLevel::Info, "a", t0 + MINUTE - 1));
        assert!(s.check(LogLevel::Warn, "a", t0 + 2));
        assert!(s.check(LogLevel::Info, "b", t0 + 2));
        assert!(s.check(LogLevel::Info, "a", t0 + MINUTE));
        assert!(!s.check(LogLevel::Info, "a", t0 + MINUTE + 1));
    }

    /// `thereafter` > 0 writes every thereafter-th entry after the first ones.
    #[test]
    fn sampler_writes_every_thereafter() {
        let s = new_sampler_with_options(MINUTE, 2, 3);
        let got: Vec<bool> = (0..8).map(|i| s.check(LogLevel::Info, "m", i)).collect();
        assert_eq!(got, [true, true, false, false, true, false, false, true]);
    }

    /// zap's fnv32a values (`hash/fnv` New32a).
    #[test]
    fn fnv32a_matches_hash_fnv() {
        assert_eq!(fnv32a(""), 0x811c9dc5);
        assert_eq!(fnv32a("a"), 0xe40c292c);
        assert_eq!(fnv32a("foobar"), 0xbf9cf968);
    }
}
