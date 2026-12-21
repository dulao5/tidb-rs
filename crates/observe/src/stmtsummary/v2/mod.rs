//! go-file: pkg/util/stmtsummary/v2/stmtsummary.go
//!
//! Persistent statements summary v2 (`D14.3` Part 2, `specs/D14.3-observability-followup/stmtsummary-v2-spec.md`).
//!
//! Slice V2-1 lands the foundational data model (`record`), 108-column factory (`column`), and
//! rotating JSON Lines file sink (`logger`), while keeping the `D14.2 O-2` top-level dispatch
//! proxies (`add`, `enabled`, `enabled_internal`) intact until Slice V2-2 wires `GlobalStmtSummary`.

pub mod column;
pub mod logger;
pub mod record;

use super::statement_summary::{BindableStmt, StmtExecInfo, StmtSummaryByDigestMap};

/// Returns whether persistent statements summary v2 (`tidb_stmt_summary_enable_persistent`)
/// is enabled in the instance configuration.
// glue: shared persistent-mode check for stmtsummary v2 dispatch
pub fn is_persistent_enabled() -> bool {
    tidb_base::config::get_global_config()
        .instance
        .stmt_summary_enable_persistent
}

/// Hook for `record::max_sql_length()` to query `GlobalStmtSummary.MaxSQLLength()` once
/// Slice V2-2 initializes the global v2 instance.
// glue: bridge from v2::record::max_sql_length to GlobalStmtSummary (populated in V2-2)
pub(crate) fn global_max_sql_length() -> Option<u32> {
    #[cfg(test)]
    if let Some(v) = TEST_MAX_SQL_LENGTH_OVERRIDE.load() {
        return Some(v);
    }
    None
}

/// Add wraps `GlobalStmtSummary.Add` and `stmtsummary.StmtSummaryByDigestMap.AddStatement`.
// go: Add L2 (GlobalStmtSummary persistent v2 wiring lands in Slice V2-2; never touches v1 map when persistent mode is enabled)
pub fn add(stmt_exec_info: &StmtExecInfo<'_>) {
    if is_persistent_enabled() {
        return;
    }
    StmtSummaryByDigestMap.add_statement(stmt_exec_info);
}

/// Enabled wraps `GlobalStmtSummary.Enabled` and `stmtsummary.StmtSummaryByDigestMap.Enabled`.
// go: Enabled L2 (GlobalStmtSummary persistent v2 wiring lands in Slice V2-2; returns false when persistent mode is enabled)
pub fn enabled() -> bool {
    if is_persistent_enabled() {
        return false;
    }
    super::enabled()
}

/// EnabledInternal wraps `GlobalStmtSummary.EnableInternalQuery` and
/// `stmtsummary.StmtSummaryByDigestMap.EnabledInternal`.
// go: EnabledInternal L2 (GlobalStmtSummary persistent v2 wiring lands in Slice V2-2; returns false when persistent mode is enabled)
pub fn enabled_internal() -> bool {
    if is_persistent_enabled() {
        return false;
    }
    super::enabled_internal()
}

/// GetMoreThanCntBindableStmt wraps `GlobalStmtSummary` and v1
/// `StmtSummaryByDigestMap.GetMoreThanCntBindableStmt` (`D13.2` Slice 6).
// go: GetMoreThanCntBindableStmt L2 (GlobalStmtSummary persistent v2 wiring lands in Slice V2-2; returns empty when persistent mode is enabled)
pub fn get_more_than_cnt_bindable_stmt(cnt: i64) -> Vec<BindableStmt> {
    if is_persistent_enabled() {
        return Vec::new();
    }
    StmtSummaryByDigestMap.get_more_than_cnt_bindable_stmt(cnt)
}

#[cfg(test)]
pub(crate) static TEST_MAX_SQL_LENGTH_OVERRIDE: test_max_sql_len::Override =
    test_max_sql_len::Override::new();

#[cfg(test)]
pub(crate) mod test_max_sql_len {
    use std::sync::atomic::{AtomicU64, Ordering};

    const UNSET: u64 = u64::MAX;

    pub(crate) struct Override(AtomicU64);

    impl Override {
        pub(super) const fn new() -> Self {
            Self(AtomicU64::new(UNSET))
        }

        pub(super) fn load(&self) -> Option<u32> {
            let v = self.0.load(Ordering::SeqCst);
            if v == UNSET { None } else { Some(v as u32) }
        }

        pub(crate) fn set(&self, v: Option<u32>) {
            self.0.store(v.map_or(UNSET, u64::from), Ordering::SeqCst);
        }
    }
}
