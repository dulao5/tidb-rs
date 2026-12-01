//! go-file: pkg/statistics/handle/logutil/logutil.go
//!
//! Statistics-scoped structured logger handles (`category = "stats"`) with sampling.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tidb_base::structured_log::{LogField, LogLevel, LogTarget, LogValue, emit};

const SAMPLE_INTERVAL_SECS: u64 = 5 * 60;
const ERR_VERBOSE_SAMPLE_INTERVAL_SECS: u64 = 10 * 60;

static LAST_SAMPLE_EPOCH_MS: AtomicU64 = AtomicU64::new(0); // N13-allow: Go sampleLoggerFactory rate-limiter state
static LAST_ERR_VERBOSE_SAMPLE_EPOCH_MS: AtomicU64 = AtomicU64::new(0); // N13-allow: Go sampleErrVerboseLoggerFactory rate-limiter state

/// Lightweight handle representing a Go `statslogutil` logger configuration.
#[derive(Clone, Copy, Debug)]
pub struct StatsLogHandle {
    target: LogTarget,
    sample_interval: Option<Duration>,
    last_ts: Option<&'static AtomicU64>, // N13-allow: pointer to process-global sampler atomic
}

impl StatsLogHandle {
    // glue: evaluate Go zapcore.NewSamplerWithOptions(interval, first=1, thereafter=0)
    pub fn should_emit(&self) -> bool {
        let (Some(interval), Some(slot)) = (self.sample_interval, self.last_ts) else {
            return true;
        };
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let window_ms = interval.as_millis() as u64;
        let prev = slot.load(Ordering::Relaxed);
        if prev != 0 && now_ms.saturating_sub(prev) < window_ms {
            return false;
        }
        slot.compare_exchange(prev, now_ms, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    }

    // glue: emit a structured log record carrying `category = "stats"`
    pub fn emit_fields(
        &self,
        level: LogLevel,
        file: &'static str,
        line: u32,
        msg: &str,
        fields: &[(&str, LogValue<'_>)],
    ) {
        if !self.should_emit() {
            return;
        }
        let mut all_fields: Vec<LogField<'_>> = Vec::with_capacity(fields.len() + 1);
        all_fields.push(LogField {
            key: "category",
            value: LogValue::Str("stats"),
        });
        for &(k, v) in fields {
            all_fields.push(LogField { key: k, value: v });
        }
        emit(self.target, level, "", file, line, msg, &all_fields);
    }
}

/// StatsLogger with category "stats" is used to log statistic related messages.
// go: StatsLogger L2 (returns a StatsLogHandle routing to tidb_base::structured_log with category="stats")
pub fn stats_logger() -> StatsLogHandle {
    StatsLogHandle {
        target: LogTarget::Main,
        sample_interval: None,
        last_ts: None,
    }
}

/// StatsErrVerboseLogger is used to log error messages with verbose details.
// go: StatsErrVerboseLogger L2 (returns a StatsLogHandle routing to LogTarget::ErrVerbose with category="stats")
pub fn stats_err_verbose_logger() -> StatsLogHandle {
    StatsLogHandle {
        target: LogTarget::ErrVerbose,
        sample_interval: None,
        last_ts: None,
    }
}

/// StatsSampleLogger with category "stats" is used to log statistic related messages
/// with sampling (1 per 5 minutes).
// go: StatsSampleLogger L2 (returns a 5-minute sampled StatsLogHandle with category="stats")
pub fn stats_sample_logger() -> StatsLogHandle {
    StatsLogHandle {
        target: LogTarget::Main,
        sample_interval: Some(Duration::from_secs(SAMPLE_INTERVAL_SECS)),
        last_ts: Some(&LAST_SAMPLE_EPOCH_MS),
    }
}

/// StatsErrVerboseSampleLogger with category "stats" is used to log statistics-related
/// messages with verbose error details and sampling (1 per 10 minutes).
// go: StatsErrVerboseSampleLogger L2 (returns a 10-minute sampled LogTarget::ErrVerbose StatsLogHandle with category="stats")
pub fn stats_err_verbose_sample_logger() -> StatsLogHandle {
    StatsLogHandle {
        target: LogTarget::ErrVerbose,
        sample_interval: Some(Duration::from_secs(ERR_VERBOSE_SAMPLE_INTERVAL_SECS)),
        last_ts: Some(&LAST_ERR_VERBOSE_SAMPLE_EPOCH_MS),
    }
}
