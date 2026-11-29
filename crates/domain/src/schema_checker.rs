//! go-file: pkg/domain/schema_checker.go
//!
//! Schema validity checker with async retry backoff (D06.5 Part 2a, spec §2.1).
//!
//! Mapping:
//! - Go's `tikv.SchemaVer` interface is [`SchemaVer`]; Go's `intSchemaVer` is [`IntSchemaVer`].
//! - Go's `SchemaChecker.Check` and `SchemaChecker.CheckBySchemaVer` are `async fn` using
//!   `tokio::time::sleep` instead of blocking `time.Sleep` (`M-BLOCK`).
//! - `related_table_ids: Option<Vec<i64>>` preserves Go's distinction between `nil` (`None`:
//!   fail on any schema version change) and an empty slice (`Some(vec![])`: temp-table-only DML).

use std::sync::Arc;
use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::time::Duration;

use tidb_base::Error;

use crate::domain::{Domain, ErrInfoSchemaChanged, ErrInfoSchemaExpired, RelatedSchemaChange};
use crate::schema_validator::{CheckResult, SchemaValidator};

/// `tikv.SchemaVer`: provides a schema metadata version for [`SchemaChecker::check_by_schema_ver`].
pub trait SchemaVer {
    // glue: interface method tikv.SchemaVer.SchemaMetaVersion
    fn schema_meta_version(&self) -> i64;
}

/// `intSchemaVer`: wraps an `i64` as a [`SchemaVer`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IntSchemaVer(pub i64);

impl SchemaVer for IntSchemaVer {
    // go: intSchemaVer.SchemaMetaVersion L1
    fn schema_meta_version(&self) -> i64 {
        self.0
    }
}

/// `SchemaOutOfDateRetryInterval`: backoff time in milliseconds before retrying (default 500 ms).
/// Stored as integer milliseconds (sub-millisecond values truncate) rather than Go's nanosecond
/// `atomic.Duration`.
pub static SCHEMA_OUT_OF_DATE_RETRY_INTERVAL_MS: AtomicU64 = AtomicU64::new(500);

/// `SchemaOutOfDateRetryTimes`: max retry count when the schema is out of date (default 10).
pub static SCHEMA_OUT_OF_DATE_RETRY_TIMES: AtomicI32 = AtomicI32::new(10);

/// Reads `SchemaOutOfDateRetryInterval` as a [`Duration`].
// glue: Go SchemaOutOfDateRetryInterval.Load()
pub fn schema_out_of_date_retry_interval() -> Duration {
    Duration::from_millis(SCHEMA_OUT_OF_DATE_RETRY_INTERVAL_MS.load(Ordering::SeqCst))
}

/// Sets `SchemaOutOfDateRetryInterval` from a [`Duration`].
// glue: Go SchemaOutOfDateRetryInterval.Store(...)
pub fn set_schema_out_of_date_retry_interval(d: Duration) {
    SCHEMA_OUT_OF_DATE_RETRY_INTERVAL_MS.store(d.as_millis() as u64, Ordering::SeqCst);
}

/// Reads `SchemaOutOfDateRetryTimes`.
// glue: Go SchemaOutOfDateRetryTimes.Load()
pub fn schema_out_of_date_retry_times() -> i32 {
    SCHEMA_OUT_OF_DATE_RETRY_TIMES.load(Ordering::SeqCst)
}

/// Sets `SchemaOutOfDateRetryTimes`.
// glue: Go SchemaOutOfDateRetryTimes.Store(...)
pub fn set_schema_out_of_date_retry_times(times: i32) {
    SCHEMA_OUT_OF_DATE_RETRY_TIMES.store(times, Ordering::SeqCst);
}

/// `SchemaChecker` is used for checking schema validity.
pub struct SchemaChecker {
    validator: Arc<SchemaValidator>,
    schema_ver: i64,
    related_table_ids: Option<Vec<i64>>,
    need_check_schema: bool,
}

/// `NewSchemaChecker` creates a new [`SchemaChecker`].
// go: NewSchemaChecker L1
pub fn new_schema_checker(
    do_: &Domain,
    schema_ver: i64,
    related_table_ids: Option<Vec<i64>>,
    need_check_schema: bool,
) -> SchemaChecker {
    SchemaChecker {
        validator: Arc::clone(do_.schema_validator()),
        schema_ver,
        related_table_ids,
        need_check_schema,
    }
}

impl SchemaChecker {
    /// Creates a [`SchemaChecker`] directly from a [`SchemaValidator`].
    // glue: constructor for callers holding a standalone SchemaValidator
    pub fn with_validator(
        validator: Arc<SchemaValidator>,
        schema_ver: i64,
        related_table_ids: Option<Vec<i64>>,
        need_check_schema: bool,
    ) -> Self {
        Self {
            validator,
            schema_ver,
            related_table_ids,
            need_check_schema,
        }
    }

    /// `Check` checks the validity of the schema version.
    // go: SchemaChecker.Check L1
    pub async fn check(&self, txn_ts: u64) -> (Option<RelatedSchemaChange>, Result<(), Error>) {
        self.check_by_schema_ver(txn_ts, &IntSchemaVer(self.schema_ver))
            .await
    }

    /// `CheckBySchemaVer` checks whether `start_schema_ver` is valid at `txn_ts`.
    // go: SchemaChecker.CheckBySchemaVer L1 [M-BLOCK]
    pub async fn check_by_schema_ver(
        &self,
        txn_ts: u64,
        start_schema_ver: &dyn SchemaVer,
    ) -> (Option<RelatedSchemaChange>, Result<(), Error>) {
        let retry_interval = schema_out_of_date_retry_interval();
        let retry_times = schema_out_of_date_retry_times().max(0);
        let related_ids = self.related_table_ids.as_deref();
        for _ in 0..retry_times {
            let (related_change, check_result) = self.validator.check(
                txn_ts,
                start_schema_ver.schema_meta_version(),
                related_ids,
                self.need_check_schema,
            );
            match check_result {
                CheckResult::Succ => return (None, Ok(())),
                CheckResult::Fail => {
                    tidb_metrics::schema_lease_error_inc(tidb_metrics::SCHEMA_LEASE_ERROR_CHANGED);
                    return (related_change, Err(ErrInfoSchemaChanged.clone()));
                }
                CheckResult::Unknown => {
                    tokio::time::sleep(retry_interval).await;
                }
            }
        }
        tidb_metrics::schema_lease_error_inc(tidb_metrics::SCHEMA_LEASE_ERROR_OUTDATED);
        (None, Err(ErrInfoSchemaExpired.clone()))
    }
}

#[cfg(test)]
mod tests {
    use tidb_model::ActionAddColumn;

    use super::*;
    use crate::TEST_GLOBAL_LOCK;
    use crate::schema_validator::new_schema_validator;

    fn ts(ms: u64) -> u64 {
        (ms << 18) | 1
    }

    #[tokio::test]
    async fn check_succeeds_fails_changed_and_expires_outdated() {
        let _guard = TEST_GLOBAL_LOCK.lock().await;
        let prev_interval = schema_out_of_date_retry_interval();
        let prev_times = schema_out_of_date_retry_times();
        set_schema_out_of_date_retry_interval(Duration::from_millis(1));
        set_schema_out_of_date_retry_times(3);

        let v = Arc::new(new_schema_validator(Duration::from_secs(5), None));
        v.update(
            ts(1_000),
            0,
            10,
            Some(&RelatedSchemaChange {
                phy_tbl_ids: vec![100],
                action_types: vec![ActionAddColumn.0 as u64],
            }),
        );

        // Within lease -> Ok.
        let checker = SchemaChecker::with_validator(Arc::clone(&v), 10, Some(vec![100]), true);
        let (chg, res) = checker.check(ts(2_000)).await;
        assert!(chg.is_none());
        assert!(res.is_ok());

        // Past lease -> retries and returns ErrInfoSchemaExpired (8027) + increments outdated.
        let outdated_before =
            tidb_metrics::schema_lease_error_total(tidb_metrics::SCHEMA_LEASE_ERROR_OUTDATED);
        let (chg, res) = checker.check(ts(10_000)).await;
        assert!(chg.is_none());
        let err = res.unwrap_err();
        assert_eq!(err.code(), tidb_base::errno::ErrInfoSchemaExpired as isize);
        assert_eq!(
            tidb_metrics::schema_lease_error_total(tidb_metrics::SCHEMA_LEASE_ERROR_OUTDATED),
            outdated_before + 1
        );

        // Related table changed -> ErrInfoSchemaChanged (8028) + increments changed.
        v.update(
            ts(2_000),
            10,
            11,
            Some(&RelatedSchemaChange {
                phy_tbl_ids: vec![100],
                action_types: vec![ActionAddColumn.0 as u64],
            }),
        );
        let changed_before =
            tidb_metrics::schema_lease_error_total(tidb_metrics::SCHEMA_LEASE_ERROR_CHANGED);
        let (_, res) = checker.check(ts(2_000)).await;
        let err = res.unwrap_err();
        assert_eq!(err.code(), tidb_base::errno::ErrInfoSchemaChanged as isize);
        assert_eq!(
            tidb_metrics::schema_lease_error_total(tidb_metrics::SCHEMA_LEASE_ERROR_CHANGED),
            changed_before + 1
        );

        set_schema_out_of_date_retry_interval(prev_interval);
        set_schema_out_of_date_retry_times(prev_times);
    }

    #[tokio::test]
    async fn check_succeeds_when_lease_renewed_during_retry() {
        let _guard = TEST_GLOBAL_LOCK.lock().await;
        let prev_interval = schema_out_of_date_retry_interval();
        let prev_times = schema_out_of_date_retry_times();
        set_schema_out_of_date_retry_interval(Duration::from_millis(5));
        set_schema_out_of_date_retry_times(40);

        let v = Arc::new(new_schema_validator(Duration::from_secs(5), None));
        v.update(ts(1_000), 0, 10, None);
        let checker = SchemaChecker::with_validator(Arc::clone(&v), 10, Some(vec![]), false);

        let v_bg = Arc::clone(&v);
        let handle = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            v_bg.update(ts(8_000), 10, 10, None);
        });

        let (_, res) = checker.check(ts(8_000)).await;
        assert!(res.is_ok());
        handle.await.unwrap();

        set_schema_out_of_date_retry_interval(prev_interval);
        set_schema_out_of_date_retry_times(prev_times);
    }
}
