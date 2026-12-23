//! go-file: pkg/resourcegroup/runaway/record.go
//!
//! Read-side data structures and formatting helpers for runaway records (`QuarantineRecord`,
//! `Record`, `NullTime`). System-table write/GC SQL builders (`gen*Stmt`, `ExecRCRestrictedSQL`,
//! `AddRunawayWatch`, `RemoveRunawayWatch`, `deleteExpiredRows`, `handleRunawayWatchDone`,
//! `writeInsert`) are `X` under owner decision D1-A.

use tidb_base::gostd::time as gotime;
use tidb_kv::copr::RunawayAction;

use crate::runaway_watches::{RunawayWatchRow, format_utc_datetime, format_watch_type};

/// Matches Go `pkg/resourcegroup/runaway/manager.go:ManualSource`.
pub const MANUAL_SOURCE: &str = "manual";

/// Matches Go `pkg/resourcegroup/runaway/record.go:NullTime` (`var NullTime time.Time`).
// glue: Go zero time.Time sentinel for UNLIMITED end_time and uninitialized syncer CheckPoint
pub fn null_time() -> gotime::Time {
    gotime::Time::default()
}

/// Record represents a runaway query event (Go `runaway.Record`).
/// Under D1-A, `tidb-rs` never writes `mysql.tidb_runaway_queries`; the struct is retained for
/// structured logging and unit tests.
#[derive(Clone, Debug)]
pub struct Record {
    pub resource_group_name: String,
    pub start_time: gotime::Time,
    pub match_type: String,
    pub action: String,
    pub sample_text: String,
    pub sql_digest: String,
    pub plan_digest: String,
    pub source: String,
    pub exceed_cause: String,
    pub repeats: usize,
}

/// Returns `true` when `t` equals Go's zero `time.Time{}`.
// glue: Go time.Time.IsZero helper
pub(crate) fn is_zero_time(t: &gotime::Time) -> bool {
    t.equal(&gotime::Time::zero())
}

/// Returns Unix milliseconds of `t` (Go `time.Time.UnixMilli()`).
// glue: Go time.Time.UnixMilli helper
pub(crate) fn time_unix_milli(t: &gotime::Time) -> i64 {
    t.unix()
        .saturating_mul(1_000)
        .saturating_add(t.nanosecond() / 1_000_000)
}

/// Compares two `gotime::Time` instants chronologically.
// glue: chronological ordering helper for gotime::Time
pub(crate) fn cmp_time(a: &gotime::Time, b: &gotime::Time) -> std::cmp::Ordering {
    (a.unix(), a.nanosecond()).cmp(&(b.unix(), b.nanosecond()))
}

/// QuarantineRecord represents one active or completed runaway watch item
/// (Go `runaway.QuarantineRecord`).
#[derive(Clone, Debug, PartialEq)]
pub struct QuarantineRecord {
    pub id: i64,
    pub resource_group_name: String,
    /// UTC start time.
    pub start_time: gotime::Time,
    /// UTC end time, or zero (`is_zero() == true`) for `UNLIMITED` (`NULL` in SQL).
    pub end_time: gotime::Time,
    /// `rmpb.RunawayWatchType` (`0=NoneWatch`, `1=Exact`, `2=Similar`, `3=Plan`).
    pub watch: i32,
    pub watch_text: String,
    pub source: String,
    pub exceed_cause: String,
    pub action: RunawayAction,
    pub switch_group_name: String,
}

/// Structured key `(resource_group_name, watch_text)` for `watchList` (R97: avoids Go's
/// `ResourceGroupName + "/" + WatchText` collision when a group name contains `/`).
// glue: R97 structured watchList map key
pub(crate) fn watch_key(resource_group_name: &str, watch_text: &str) -> (String, String) {
    (resource_group_name.to_owned(), watch_text.to_owned())
}

impl QuarantineRecord {
    /// Returns the watch-list deduplication key.
    // go: QuarantineRecord.getRecordKey L2 (structured (resource_group_name, watch_text) tuple key per R97)
    pub(crate) fn get_record_key(&self) -> (String, String) {
        watch_key(&self.resource_group_name, &self.watch_text)
    }

    /// Returns `switch_group_name` only when `action == SwitchGroup`, else `""`.
    // go: QuarantineRecord.getSwitchGroupName L1
    pub(crate) fn get_switch_group_name(&self) -> &str {
        if self.action == RunawayAction::SwitchGroup {
            &self.switch_group_name
        } else {
            ""
        }
    }

    /// Returns the exceed cause (`rule` column).
    // go: QuarantineRecord.GetExceedCause L1
    pub fn get_exceed_cause(&self) -> &str {
        &self.exceed_cause
    }

    /// Formats the action string matching `rmpb.RunawayAction.String()` (or
    /// `SwitchGroup(<name>)`).
    // go: QuarantineRecord.GetActionString L1
    pub fn get_action_string(&self) -> String {
        if self.action == RunawayAction::SwitchGroup {
            format!("{}({})", self.action.as_str(), self.switch_group_name)
        } else {
            self.action.as_str().to_owned()
        }
    }

    /// Formats this watch record for `INFORMATION_SCHEMA.RUNAWAY_WATCHES`
    /// (`pkg/executor/infoschema_reader.go:3818-3846`).
    // glue: format QuarantineRecord into INFORMATION_SCHEMA.RUNAWAY_WATCHES row
    pub fn to_watch_row(&self) -> RunawayWatchRow {
        let end_time = if is_zero_time(&self.end_time) {
            "UNLIMITED".to_owned()
        } else {
            format_utc_datetime(&self.end_time)
        };
        RunawayWatchRow {
            id: self.id,
            resource_group_name: self.resource_group_name.clone(),
            start_time: format_utc_datetime(&self.start_time),
            end_time,
            watch: format_watch_type(i64::from(self.watch)),
            watch_text: self.watch_text.clone(),
            source: self.source.clone(),
            action: self.get_action_string(),
            rule: self.get_exceed_cause().to_owned(),
        }
    }
}
