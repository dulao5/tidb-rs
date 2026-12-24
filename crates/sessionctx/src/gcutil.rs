//! go-file: pkg/util/gcutil/gcutil.go (read-path snapshot GC safe-point validation, D00.3)
//!
//! Snapshot GC safe-point validation (`ValidateSnapshot`, `ValidateSnapshotWithGCSafePoint`,
//! `GetGCSafePoint`) used by `SET @@tidb_snapshot` (`pkg/executor/set.go:237`), plus
//! `client-go/util.CompatibleParseGCTime`.

#![allow(non_upper_case_globals)]

use tidb_base::Error;
use tidb_base::errors;
use tidb_base::gofmt::Arg;
use tidb_base::gostd::time as gotime;

use crate::expropt::{RestrictedSqlArg, RestrictedSqlOptions, SQLExecutor};
use crate::variable::error::ErrSnapshotTooOld;
use crate::variable::go_time_to_ts;

/// `gcutil.selectVariableValueSQL`.
const SELECT_VARIABLE_VALUE_SQL: &str =
    "SELECT HIGH_PRIORITY variable_value FROM mysql.tidb WHERE variable_name=%?";

/// `client-go/util.GCTimeFormat`.
pub const GCTimeFormat: &str = "20060102-15:04:05.000 -0700";

/// `client-go/util.CompatibleParseGCTime`: parses a GC safe-point timestamp string stored in
/// `mysql.tidb` (`"20060102-15:04:05[.NNN] -0700"`), falling back to stripping the trailing
/// space-separated zone abbreviation field (old format `"20060102-15:04:05 -0700 MST"`).
// go-dep: github.com/tikv/client-go/v2/util.CompatibleParseGCTime L1
pub fn compatible_parse_gc_time(value: &str) -> Result<gotime::Time, Error> {
    if let Ok(t) = gotime::Time::parse_gc_time(value) {
        return Ok(t);
    }
    let parts: Vec<&str> = value.split(' ').collect();
    if parts.len() > 1 {
        let prefix = parts[..parts.len() - 1].join(" ");
        if let Ok(t) = gotime::Time::parse_gc_time(&prefix) {
            return Ok(t);
        }
    }
    Err(errors::errorf(
        "string \"%v\" doesn't has a prefix that matches format \"%v\"",
        &[Arg::from(value.to_owned()), Arg::from(GCTimeFormat)],
    ))
}

/// `model.TSConvert2Time(ts)` (`pkg/meta/model/bdr.go:125`): converts a TSO into a local
/// `time.Time` (`time.UnixMilli(int64(ts >> 18))`).
// glue: model.TSConvert2Time helper for ErrSnapshotTooOld formatting
fn ts_convert_2_time(ts: u64) -> gotime::Time {
    let physical_ms = (ts >> 18) as i64;
    let sec = physical_ms.div_euclid(1000);
    let ms = physical_ms.rem_euclid(1000);
    gotime::unix(sec, ms * 1_000_000).in_loc(&gotime::local())
}

/// ValidateSnapshot checks that the newly set snapshot time is after GC safe point time.
// go: ValidateSnapshot L1 [M-CTX]
pub async fn validate_snapshot(
    exec: Option<&dyn SQLExecutor>,
    snapshot_ts: u64,
) -> Result<(), Error> {
    let safe_point_ts = get_gc_safe_point(exec).await?;
    if safe_point_ts > snapshot_ts {
        return Err(ErrSnapshotTooOld
            .gen_with_stack_by_args(vec![Arg::from(ts_convert_2_time(safe_point_ts).string())]));
    }
    Ok(())
}

/// ValidateSnapshotWithGCSafePoint checks that the newly set snapshot time is after GC safe point time.
// go: ValidateSnapshotWithGCSafePoint L1
pub fn validate_snapshot_with_gc_safe_point(
    snapshot_ts: u64,
    safe_point_ts: u64,
) -> Result<(), Error> {
    if safe_point_ts > snapshot_ts {
        return Err(ErrSnapshotTooOld
            .gen_with_stack_by_args(vec![Arg::from(ts_convert_2_time(safe_point_ts).string())]));
    }
    Ok(())
}

/// GetGCSafePoint loads GC safe point time from `mysql.tidb`.
// go: GetGCSafePoint L1 [M-CTX]
pub async fn get_gc_safe_point(exec: Option<&dyn SQLExecutor>) -> Result<u64, Error> {
    let Some(exec) = exec else {
        return Err(errors::new("can not get 'tikv_gc_safe_point'"));
    };
    let res = exec
        .exec_restricted_sql_async(
            SELECT_VARIABLE_VALUE_SQL,
            &[RestrictedSqlArg::Str("tikv_gc_safe_point")],
            RestrictedSqlOptions {
                internal_request_source: Some(tidb_kv::option::InternalTxnGC),
                ignore_warning: false,
                inspection_table_cache: None,
            },
        )
        .await?;
    if res.rows.len() != 1 || res.rows[0].is_empty() {
        return Err(errors::new("can not get 'tikv_gc_safe_point'"));
    }
    let safe_point_string = String::from_utf8_lossy(res.rows[0][0].get_string());
    let safe_point_time = compatible_parse_gc_time(&safe_point_string)?;
    Ok(go_time_to_ts(&safe_point_time))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compatible_parse_gc_time_handles_new_old_and_invalid_formats() {
        let t1 = compatible_parse_gc_time("20261223-15:04:05.123 +0800").unwrap();
        let t2 = compatible_parse_gc_time("20261223-15:04:05.123 +0800 CST").unwrap();
        assert_eq!(go_time_to_ts(&t1), go_time_to_ts(&t2));

        let t3 = compatible_parse_gc_time("20261223-15:04:05 +0000").unwrap();
        assert_eq!(t3.unix(), 1_798_038_245);

        let err = compatible_parse_gc_time("not-a-gc-time").unwrap_err();
        assert_eq!(
            err.to_string(),
            "string \"not-a-gc-time\" doesn't has a prefix that matches format \"20060102-15:04:05.000 -0700\""
        );
    }

    #[test]
    fn validate_snapshot_with_gc_safe_point_error_code_and_message() {
        let safe_ts = go_time_to_ts(&compatible_parse_gc_time("20261223-15:04:05 +0000").unwrap());
        validate_snapshot_with_gc_safe_point(safe_ts, safe_ts).unwrap();
        validate_snapshot_with_gc_safe_point(safe_ts + 1, safe_ts).unwrap();

        let err = validate_snapshot_with_gc_safe_point(safe_ts - 1, safe_ts).unwrap_err();
        assert_eq!(err.code(), 8055);
        let expected_time = ts_convert_2_time(safe_ts).string();
        assert_eq!(
            err.to_string(),
            format!("[variable:8055]snapshot is older than GC safe point {expected_time}")
        );
    }
}
