//! Control-plane metadata & system-table read isolation policy (D06.5 §2.6.2):
//! - Request priority (`CommandPri::High`) + internal `RequestSource` (`RequestSourceInternal`,
//!   `InternalTxnMeta` / `InternalTxnPrivilege` / `InternalTxnSysVar`);
//! - Tiered per-try read timeouts (`1s` default for probes / incremental diffs / MDL scans vs
//!   `5s` within `3s–10s` for full schema & table scans);
//! - Fast jittered backoff retries (`200ms -> 500ms -> 1s`) capped cleanly inside `schema_lease`,
//!   while failing immediately without retry on genuine incompatible-metadata / semantic errors.

use std::time::{Duration, Instant};

use tidb_base::Error;
use tidb_base::incompatible_metadata::{
    is_incompatible_metadata, is_strict_json_metadata_error, unknown_schema_diff_action,
};
use tidb_kv::kv::{PriorityHigh, Snapshot};
use tidb_kv::option::{Priority, RequestSourceInternal, RequestSourceType, TiKVClientReadTimeout};
use tokio::sync::watch;

use crate::domain::get_flashback_start_ts_from_error_msg;
use crate::syncer::wait_watch_true;

/// Default per-try timeout for short metadata probes (`SchemaVersion`, incremental `Diff`,
/// `MetaDataLock`, L1 bootstrap check, and MDL `tidb_mdl_info` probes).
pub const DEFAULT_META_PROBE_TIMEOUT: Duration = Duration::from_secs(1);

/// Default per-try timeout for full schema & system-table scans (`fetch_all_schemas_with_tables`,
/// `list_tables`, full `mysql.*` table scans), kept within `3s–10s` so large-table loads are not
/// aborted prematurely.
pub const DEFAULT_META_FULL_LOAD_TIMEOUT: Duration = Duration::from_secs(5);

/// Default bounded jitter percentage applied symmetrically (`±20%`) around each retry step.
pub const DEFAULT_META_JITTER_PERCENT: u8 = 20;

/// Metadata read tier selecting the per-try read timeout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetaReadTier {
    /// Short point/probe/diff/MDL reads (`1s` default).
    Probe,
    /// Full schema / DB table scans (`5s` default, inside `3s–10s`).
    FullLoad,
}

/// Configurable control-plane metadata read isolation, timeout tier, and fast retry policy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MetaReadPolicy {
    /// Per-try timeout for [`MetaReadTier::Probe`].
    pub probe_timeout: Duration,
    /// Per-try timeout for [`MetaReadTier::FullLoad`].
    pub full_load_timeout: Duration,
    /// Base backoff delays between transient read retries (`200ms -> 500ms -> 1s`).
    pub retry_backoffs: Vec<Duration>,
    /// Bounded symmetric jitter percentage `[0..=100]` (`20` = `±20%`).
    pub jitter_percent: u8,
    /// Optional explicit upper bound for total retry elapsed time; `None` defaults to
    /// `schema_lease / 2` so retries remain well inside the node's schema lease.
    pub max_retry_budget: Option<Duration>,
}

impl Default for MetaReadPolicy {
    // glue: default §2.6.2 control-plane meta read isolation policy
    fn default() -> Self {
        Self {
            probe_timeout: DEFAULT_META_PROBE_TIMEOUT,
            full_load_timeout: DEFAULT_META_FULL_LOAD_TIMEOUT,
            retry_backoffs: vec![
                Duration::from_millis(200),
                Duration::from_millis(500),
                Duration::from_millis(1000),
            ],
            jitter_percent: DEFAULT_META_JITTER_PERCENT,
            max_retry_budget: None,
        }
    }
}

impl MetaReadPolicy {
    /// Returns the per-try timeout duration for `tier`.
    // glue: select probe vs full-load timeout duration
    pub fn timeout_for(&self, tier: MetaReadTier) -> Duration {
        match tier {
            MetaReadTier::Probe => self.probe_timeout,
            MetaReadTier::FullLoad => self.full_load_timeout,
        }
    }

    /// Returns the per-try timeout in milliseconds (`0` when disabled).
    // glue: convert tiered timeout to TiKVClientReadTimeout milliseconds
    pub fn timeout_ms(&self, tier: MetaReadTier) -> u64 {
        let d = self.timeout_for(tier);
        if d.is_zero() {
            return 0;
        }
        d.as_millis().clamp(1, u64::MAX as u128) as u64
    }

    /// Applies high request priority, internal `RequestSource`, and the tiered
    /// `TiKVClientReadTimeout` onto a snapshot handle used for control-plane reads.
    // glue: apply control-plane priority, internal source, and tiered timeout to KV snapshot
    pub fn apply_snapshot_options(
        &self,
        snap: &dyn Snapshot,
        tier: MetaReadTier,
        source_type: &str,
    ) {
        snap.set_option(Priority, Box::new(PriorityHigh));
        snap.set_option(RequestSourceInternal, Box::new(true));
        snap.set_option(RequestSourceType, Box::new(source_type.to_owned()));
        let timeout_ms = self.timeout_ms(tier);
        if timeout_ms > 0 {
            snap.set_option(TiKVClientReadTimeout, Box::new(timeout_ms));
        }
    }

    /// Computes the maximum retry budget allowed within `schema_lease`.
    // glue: compute retry budget bounded by schema_lease
    pub fn effective_retry_budget(&self, schema_lease: Duration) -> Duration {
        match self.max_retry_budget {
            Some(cap) => cap.min(schema_lease),
            None => schema_lease / 2,
        }
    }

    /// Returns the jittered delay for zero-based `retry_index` (`None` once retries are
    /// exhausted).
    // glue: compute symmetric jittered backoff delay for retry attempt
    pub fn jittered_delay(&self, retry_index: usize) -> Option<Duration> {
        let base = *self.retry_backoffs.get(retry_index)?;
        if base.is_zero() || self.jitter_percent == 0 {
            return Some(base);
        }
        let pct = u128::from(self.jitter_percent.min(100));
        let base_ns = base.as_nanos();
        let span = (base_ns * pct) / 100;
        if span == 0 {
            return Some(base);
        }
        let raw = u64::from_le_bytes(uuid::Uuid::new_v4().as_bytes()[..8].try_into().unwrap());
        let delta = u128::from(raw) % (2 * span + 1);
        let nanos = (base_ns - span + delta).min(u64::MAX as u128) as u64;
        Some(Duration::from_nanos(nanos))
    }

    /// Returns the sleep delay to wait before retry `retry_index + 1` if it still fits within
    /// the remaining budget derived from `schema_lease`.
    // glue: budget-checked retry sleep duration
    pub fn sleep_delay(
        &self,
        retry_index: usize,
        started: Instant,
        schema_lease: Duration,
    ) -> Option<Duration> {
        let delay = self.jittered_delay(retry_index)?;
        let budget = self.effective_retry_budget(schema_lease);
        let elapsed = started.elapsed();
        if elapsed >= budget {
            return None;
        }
        let remaining = budget.saturating_sub(elapsed);
        if delay > remaining {
            return None;
        }
        Some(delay)
    }

    /// Returns `false` for deterministic / incompatible-metadata / missing-object errors that must
    /// fail fast without burning retry budget (`L2–L4`, `blocked-by`, `ErrDBNotExists`,
    /// `ErrTableNotExists`, flashback, or `ErrGCTooEarly`).
    // glue: classify transient vs fast-fail metadata read errors
    pub fn is_retryable_meta_error(err: &Error) -> bool {
        if is_incompatible_metadata(err)
            || is_strict_json_metadata_error(err)
            || unknown_schema_diff_action(err).is_some()
            || tidb_base::blocked::blocked_by(err).is_some()
            || tidb_infoschema::meta::ErrDBNotExists.equal(err)
            || tidb_infoschema::error::ErrDatabaseNotExists.equal(err)
            || tidb_infoschema::error::ErrTableNotExists.equal(err)
            || tidb_kv::error::ErrNotExist.equal(err)
            || get_flashback_start_ts_from_error_msg(err) != 0
            || u16::try_from(err.code()).ok() == Some(tidb_base::errno::ErrGCTooEarly)
        {
            return false;
        }
        true
    }

    /// Executes `op` with fast bounded jittered retries inside `schema_lease`, cancelling sleeps
    /// immediately if `exit_rx` signals shutdown and failing fast when `should_retry` returns
    /// `false`.
    pub async fn retry_budgeted<T, E, Fut, Op, ShouldRetry>(
        &self,
        schema_lease: Duration,
        mut exit_rx: Option<&mut watch::Receiver<bool>>,
        mut should_retry: ShouldRetry,
        mut op: Op,
    ) -> Result<T, E>
    where
        Op: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T, E>>,
        ShouldRetry: FnMut(&E) -> bool,
    {
        let started = Instant::now();
        let mut retry_idx = 0usize;
        loop {
            match op().await {
                Ok(v) => return Ok(v),
                Err(err) => {
                    if !should_retry(&err) {
                        return Err(err);
                    }
                    let Some(delay) = self.sleep_delay(retry_idx, started, schema_lease) else {
                        return Err(err);
                    };
                    retry_idx += 1;
                    if let Some(rx) = exit_rx.as_deref_mut() {
                        if *rx.borrow() {
                            return Err(err);
                        }
                        tokio::select! {
                            biased;
                            _ = wait_watch_true(rx) => return Err(err),
                            _ = tokio::time::sleep(delay) => {}
                        }
                    } else {
                        tokio::time::sleep(delay).await;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tidb_base::incompatible_metadata::{
        incompatible_systable_err, strict_json_decode_err, unknown_schema_diff_err,
    };

    #[test]
    fn default_policy_uses_tiered_timeouts_and_bounded_jitter() {
        let p = MetaReadPolicy::default();
        assert_eq!(p.timeout_for(MetaReadTier::Probe), Duration::from_secs(1));
        assert_eq!(
            p.timeout_for(MetaReadTier::FullLoad),
            Duration::from_secs(5)
        );
        assert_eq!(
            p.retry_backoffs,
            vec![
                Duration::from_millis(200),
                Duration::from_millis(500),
                Duration::from_millis(1000),
            ]
        );
        for _ in 0..32 {
            let d0 = p.jittered_delay(0).unwrap();
            let d1 = p.jittered_delay(1).unwrap();
            let d2 = p.jittered_delay(2).unwrap();
            assert!((160..=240).contains(&(d0.as_millis() as u64)), "{d0:?}");
            assert!((400..=600).contains(&(d1.as_millis() as u64)), "{d1:?}");
            assert!((800..=1200).contains(&(d2.as_millis() as u64)), "{d2:?}");
        }
        assert!(p.jittered_delay(3).is_none());
    }

    #[test]
    fn non_retryable_errors_skip_retry() {
        assert!(!MetaReadPolicy::is_retryable_meta_error(
            &unknown_schema_diff_err(250)
        ));
        assert!(!MetaReadPolicy::is_retryable_meta_error(
            &incompatible_systable_err("mysql", "tidb_mdl_info", Some(6), "")
        ));
        assert!(!MetaReadPolicy::is_retryable_meta_error(
            &strict_json_decode_err("unknown field")
        ));
        assert!(!MetaReadPolicy::is_retryable_meta_error(
            &tidb_infoschema::error::ErrTableNotExists
        ));
        assert!(!MetaReadPolicy::is_retryable_meta_error(
            &tidb_base::blocked::blocked("D07.1", "stub")
        ));
        assert!(MetaReadPolicy::is_retryable_meta_error(
            &tidb_base::errors::new("TiKV read timed out after 1000ms")
        ));
    }

    #[tokio::test]
    async fn retry_budgeted_recovers_transient_error_and_skips_incompatible() {
        let p = MetaReadPolicy {
            probe_timeout: Duration::from_millis(20),
            full_load_timeout: Duration::from_millis(60),
            retry_backoffs: vec![
                Duration::from_millis(2),
                Duration::from_millis(5),
                Duration::from_millis(10),
            ],
            jitter_percent: 20,
            max_retry_budget: Some(Duration::from_secs(2)),
        };

        let attempts = AtomicUsize::new(0);
        let val = p
            .retry_budgeted(
                Duration::from_secs(5),
                None,
                MetaReadPolicy::is_retryable_meta_error,
                || async {
                    let n = attempts.fetch_add(1, Ordering::SeqCst);
                    if n < 2 {
                        Err(tidb_base::errors::new("transient timeout"))
                    } else {
                        Ok(42)
                    }
                },
            )
            .await
            .unwrap();
        assert_eq!(val, 42);
        assert_eq!(attempts.load(Ordering::SeqCst), 3);

        // Incompatible metadata error MUST NOT retry.
        let incompat_attempts = AtomicUsize::new(0);
        let err = p
            .retry_budgeted::<(), _, _, _, _>(
                Duration::from_secs(5),
                None,
                MetaReadPolicy::is_retryable_meta_error,
                || async {
                    incompat_attempts.fetch_add(1, Ordering::SeqCst);
                    Err(incompatible_systable_err("mysql", "user", Some(6), ""))
                },
            )
            .await
            .unwrap_err();
        assert!(is_incompatible_metadata(&err));
        assert_eq!(incompat_attempts.load(Ordering::SeqCst), 1);

        // Budget smaller than first backoff does not exceed lease.
        let tiny_attempts = AtomicUsize::new(0);
        let _ = p
            .retry_budgeted::<(), _, _, _, _>(
                Duration::from_millis(1),
                None,
                MetaReadPolicy::is_retryable_meta_error,
                || async {
                    tiny_attempts.fetch_add(1, Ordering::SeqCst);
                    Err(tidb_base::errors::new("transient"))
                },
            )
            .await
            .unwrap_err();
        assert_eq!(tiny_attempts.load(Ordering::SeqCst), 1);
    }
}
