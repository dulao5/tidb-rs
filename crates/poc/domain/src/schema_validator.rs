//! Thin adapter around [`tidb_domain::SchemaValidator`] for the PoC sync loop (ADR 0005).
//!
//! The canonical port of Go's `pkg/domain/schema_validator.go` and `pkg/domain/schema_checker.go`
//! lives in `crates/domain`. This wrapper preserves the PoC's ADR 0005 MDL-on assumption and
//! local-clock admission helpers until `crates/poc/domain` is retired.

use std::time::Duration;
use std::time::Instant;

pub use tidb_domain::CheckResult;

/// Errors of schema checks (matching Go's `ErrInfoSchemaChanged` / `ErrInfoSchemaExpired`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SchemaCheckError {
    #[error(
        "Information schema is changed during the execution of the statement(for example, table definition may be updated by other DDL ran in parallel). If you see this error often, try increasing `tidb_max_delta_schema_count`"
    )]
    Changed,
    #[error(
        "Information schema is out of date: schema failed to update in 1 lease, please make sure TiDB can connect to TiKV"
    )]
    Expired,
}

impl SchemaCheckError {
    /// MySQL error code (`8028` / `8027`).
    pub fn code(self) -> u16 {
        match self {
            SchemaCheckError::Changed => 8028,
            SchemaCheckError::Expired => 8027,
        }
    }
}

/// Wrapper around [`tidb_domain::SchemaValidator`] applying the PoC's ADR 0005 MDL-on assumption
/// (older schema versions pass unless invalidated by `restart`).
#[derive(Clone, Debug)]
pub(crate) struct SchemaValidator(tidb_domain::SchemaValidator);

impl SchemaValidator {
    pub(crate) fn new(lease: Duration) -> SchemaValidator {
        let inner = tidb_domain::new_schema_validator(lease, None);
        // Never emit Prometheus metrics from the PoC registry adapter: Go's schema validator
        // metrics are owned exclusively by `tidb_domain::Domain` (`--new-stack != off`).
        inner.set_emit_metrics(false);
        SchemaValidator(inner)
    }

    pub(crate) fn set_emit_logs(&self, enabled: bool) {
        self.0.set_emit_logs(enabled);
    }

    pub(crate) fn is_started(&self) -> bool {
        self.0.is_started()
    }

    pub(crate) fn stop(&mut self) {
        self.0.stop();
    }

    /// Restarts the validator using the currently loaded schema version.
    pub(crate) fn restart(&mut self, loaded_ver: i64) {
        self.0.restart_at(loaded_ver);
    }

    pub(crate) fn reset(&mut self) {
        self.0.reset();
    }

    /// Forget the lease, so that only a reload that comes later renews it (ADR 0005 joining).
    pub(crate) fn forget_lease(&mut self) {
        self.0.forget_lease();
    }

    /// Renew the schema lease after a reload at `lease_grant_ts` (requested at `requested_at`).
    pub(crate) fn update(
        &mut self,
        lease_grant_ts: u64,
        requested_at: Instant,
        old_ver: i64,
        curr_ver: i64,
    ) {
        self.0
            .update_with_requested_at(lease_grant_ts, requested_at, old_ver, curr_ver, None);
    }

    /// Whether the lease has expired at `now` (local monotonic clock).
    pub(crate) fn is_lease_expired(&self, now: Instant) -> bool {
        self.0.is_lease_expired_at(now)
    }

    /// Whether a statement using `schema_ver` may use its reads at `txn_ts` (MDL always on).
    pub(crate) fn check(&self, txn_ts: u64, schema_ver: i64) -> CheckResult {
        self.0
            .check_with_mdl(txn_ts, schema_ver, Some(&[]), false, true)
            .1
    }

    /// Local-clock variant of [`SchemaValidator::check`] for reads without a TSO (MaxTS point gets).
    pub(crate) fn check_now(&self, now: Instant, schema_ver: i64) -> CheckResult {
        self.0
            .check_now_with_mdl(now, schema_ver, Some(&[]), false, true)
            .1
    }
}

/// Backoff configuration for waiting on a reload to renew an expired lease.
#[derive(Clone, Copy, Debug)]
pub struct SchemaCheckRetry {
    pub interval: Duration,
    pub times: u32,
}

impl Default for SchemaCheckRetry {
    fn default() -> Self {
        SchemaCheckRetry {
            interval: Duration::from_millis(500),
            times: 10,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LEASE: Duration = Duration::from_secs(45);

    /// A TSO whose physical part is `ms`.
    fn ts(ms: u64) -> u64 {
        ms << 18 | 7
    }

    #[test]
    fn within_the_lease_succeeds_after_it_unknown() {
        let t0 = Instant::now();
        let mut v = SchemaValidator::new(LEASE);
        // Nothing loaded yet: no lease.
        assert_eq!(v.check(ts(1_000), 0), CheckResult::Unknown);
        assert!(v.is_lease_expired(t0));
        v.update(ts(1_000), t0, 0, 10);
        assert_eq!(v.check(ts(1_000), 10), CheckResult::Succ);
        assert_eq!(v.check(ts(1_000 + 44_999), 10), CheckResult::Succ);
        // Go: expire = grant + lease - 1 ms; a TS after it is unknown.
        assert_eq!(v.check(ts(1_000 + 45_000), 10), CheckResult::Unknown);
        assert!(!v.is_lease_expired(t0 + LEASE - Duration::from_millis(2)));
        assert!(v.is_lease_expired(t0 + LEASE));
        assert_eq!(
            v.check_now(t0 + Duration::from_secs(44), 10),
            CheckResult::Succ
        );
        assert_eq!(v.check_now(t0 + LEASE, 10), CheckResult::Unknown);
        // A reload renews the lease even if the version did not change.
        v.update(ts(30_000), t0 + Duration::from_secs(29), 10, 10);
        assert_eq!(v.check(ts(1_000 + 45_000), 10), CheckResult::Succ);
        assert!(!v.is_lease_expired(t0 + LEASE));
    }

    #[test]
    fn older_versions_pass_with_mdl_and_restart_fails_them() {
        let t0 = Instant::now();
        let mut v = SchemaValidator::new(LEASE);
        v.update(ts(1_000), t0, 0, 10);
        v.update(ts(2_000), t0, 10, 11);
        // A statement admitted on 10 while 11 was installed: the MDL protocol held the owner.
        assert_eq!(v.check(ts(2_000), 10), CheckResult::Succ);
        // Even past the lease (Go checks the lease only for the latest version).
        assert_eq!(v.check(ts(100_000), 10), CheckResult::Succ);
        // Stopped: unknown, and updates are ignored.
        v.stop();
        assert!(!v.is_started());
        assert_eq!(v.check(ts(2_000), 11), CheckResult::Unknown);
        v.update(ts(3_000), t0, 11, 12);
        assert_eq!(v.check(ts(2_000), 11), CheckResult::Unknown);
        // Restarted with 12 loaded: older versions fail.
        v.restart(12);
        v.update(ts(3_000), t0, 11, 12);
        assert_eq!(v.check(ts(3_000), 11), CheckResult::Fail);
        assert_eq!(v.check(ts(3_000), 12), CheckResult::Succ);
        v.reset();
        assert_eq!(v.check(ts(3_000), 11), CheckResult::Succ);
    }

    #[test]
    fn forget_lease_needs_a_new_update() {
        let t0 = Instant::now();
        let mut v = SchemaValidator::new(LEASE);
        v.update(ts(1_000), t0, 0, 10);
        v.forget_lease();
        assert!(v.is_lease_expired(t0));
        assert_eq!(v.check(ts(1_000), 10), CheckResult::Unknown);
        v.update(ts(1_500), t0, 10, 10);
        assert_eq!(v.check(ts(1_500), 10), CheckResult::Succ);
    }

    #[test]
    fn errors_use_go_codes_and_messages() {
        assert_eq!(SchemaCheckError::Expired.code(), 8027);
        assert_eq!(SchemaCheckError::Changed.code(), 8028);
        assert!(
            SchemaCheckError::Expired
                .to_string()
                .starts_with("Information schema is out of date")
        );
    }
}
