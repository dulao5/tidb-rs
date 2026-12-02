//! go-file: pkg/statistics/handle/logutil/logutil.go
//!
//! Statistics-scoped structured logger handles (`category = "stats"`) with per-`(level, msg)`
//! monotonic sampling matching Go `zapcore.NewSamplerWithOptions(interval, first=1, thereafter=0)`.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use tidb_base::structured_log::{LogLevel, LogTarget};

const SAMPLE_INTERVAL_SECS: u64 = 5 * 60;
const ERR_VERBOSE_SAMPLE_INTERVAL_SECS: u64 = 10 * 60;
const SAMPLER_BUCKETS: usize = 4096;

type SamplerBuckets = Box<[AtomicU64; SAMPLER_BUCKETS]>; // N13-allow: process-global log sampler 4096-bucket array

static MONOTONIC_EPOCH: OnceLock<Instant> = OnceLock::new(); // N13-allow: process-wide monotonic clock anchor for log sampler
static SAMPLE_BUCKETS: OnceLock<SamplerBuckets> = OnceLock::new(); // N13-allow: Go sampleLoggerFactory 4096-bucket rate-limiter state
static ERR_VERBOSE_SAMPLE_BUCKETS: OnceLock<SamplerBuckets> = OnceLock::new(); // N13-allow: Go sampleErrVerboseLoggerFactory 4096-bucket rate-limiter state

// glue: monotonic milliseconds since process sampler epoch (offset by +1 so 0 means "never emitted")
fn monotonic_now_ms() -> u64 {
    let epoch = MONOTONIC_EPOCH.get_or_init(Instant::now);
    (epoch.elapsed().as_millis() as u64).saturating_add(1)
}

// glue: FNV-1a bucket index for `(level, msg)` matching zap's 4096-bucket sampler
fn sampler_bucket(level: LogLevel, msg: &str) -> usize {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    hash ^= level as u8 as u64;
    hash = hash.wrapping_mul(0x0100_0000_01b3);
    for &b in msg.as_bytes() {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    (hash as usize) & (SAMPLER_BUCKETS - 1)
}

// glue: lazily allocate zeroed 4096-bucket atomic array
fn init_buckets() -> SamplerBuckets {
    let vec: Vec<AtomicU64> = (0..SAMPLER_BUCKETS) // N13-allow: process-global log sampler bucket array constructor
        .map(|_| AtomicU64::new(0)) // N13-allow: process-global log sampler bucket element constructor
        .collect();
    vec.into_boxed_slice()
        .try_into()
        .unwrap_or_else(|_| unreachable!("SAMPLER_BUCKETS length mismatch"))
}

/// Lightweight handle representing a Go `statslogutil` logger configuration.
#[derive(Clone, Copy, Debug)]
pub struct StatsLogHandle {
    target: LogTarget,
    sample_interval: Option<Duration>,
    buckets: Option<&'static OnceLock<SamplerBuckets>>, // N13-allow: reference to process-global sampler bucket table
}

impl StatsLogHandle {
    /// Returns the configured [`LogTarget`].
    // glue: target accessor for StatsLogHandle
    pub fn target(&self) -> LogTarget {
        self.target
    }

    // glue: evaluate Go zapcore.NewSamplerWithOptions(interval, first=1, thereafter=0) keyed by (level, msg)
    pub fn should_emit(&self, level: LogLevel, msg: &str) -> bool {
        let (Some(interval), Some(buckets_lock)) = (self.sample_interval, self.buckets) else {
            return true;
        };
        let buckets = buckets_lock.get_or_init(init_buckets);
        let slot = &buckets[sampler_bucket(level, msg)];
        let now_ms = monotonic_now_ms();
        let window_ms = interval.as_millis() as u64;
        let prev = slot.load(Ordering::Relaxed);
        if prev != 0 && now_ms.saturating_sub(prev) < window_ms {
            return false;
        }
        slot.compare_exchange(prev, now_ms, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    }
}

/// StatsLogger with category "stats" is used to log statistic related messages.
// go: StatsLogger L2 (returns a StatsLogHandle routing to tidb_base::structured_log with category="stats")
pub fn stats_logger() -> StatsLogHandle {
    StatsLogHandle {
        target: LogTarget::Main,
        sample_interval: None,
        buckets: None,
    }
}

/// StatsErrVerboseLogger is used to log error messages with verbose details.
// go: StatsErrVerboseLogger L2 (returns a StatsLogHandle routing to LogTarget::ErrVerbose with category="stats")
pub fn stats_err_verbose_logger() -> StatsLogHandle {
    StatsLogHandle {
        target: LogTarget::ErrVerbose,
        sample_interval: None,
        buckets: None,
    }
}

/// StatsSampleLogger with category "stats" is used to log statistic related messages
/// with sampling (1 per 5 minutes per `(level, msg)` bucket).
// go: StatsSampleLogger L2 (returns a 5-minute per-(level, msg) sampled StatsLogHandle with category="stats")
pub fn stats_sample_logger() -> StatsLogHandle {
    StatsLogHandle {
        target: LogTarget::Main,
        sample_interval: Some(Duration::from_secs(SAMPLE_INTERVAL_SECS)),
        buckets: Some(&SAMPLE_BUCKETS),
    }
}

/// StatsErrVerboseSampleLogger with category "stats" is used to log statistics-related
/// messages with verbose error details and sampling (1 per 10 minutes per `(level, msg)` bucket).
// go: StatsErrVerboseSampleLogger L2 (returns a 10-minute per-(level, msg) sampled LogTarget::ErrVerbose StatsLogHandle with category="stats")
pub fn stats_err_verbose_sample_logger() -> StatsLogHandle {
    StatsLogHandle {
        target: LogTarget::ErrVerbose,
        sample_interval: Some(Duration::from_secs(ERR_VERBOSE_SAMPLE_INTERVAL_SECS)),
        buckets: Some(&ERR_VERBOSE_SAMPLE_BUCKETS),
    }
}
