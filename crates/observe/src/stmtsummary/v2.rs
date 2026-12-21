//! go-file: pkg/util/stmtsummary/v2/stmtsummary.go
//!
//! Public v1/v2 dispatch wrappers (`D14.2 O-2`, Owner ruling V2-A).
//!
//! Keeps v1 [`super::statement_summary`] as a pure L1 port while centralizing the
//! `tidb_stmt_summary_enable_persistent` dispatch in one module. When persistent mode is
//! enabled, `GlobalStmtSummary` is not ported yet (`D14.3`), so `enabled()` /
//! `enabled_internal()` return `false` and `add()` is a no-op, ensuring v1
//! `StmtSummaryByDigestMap` is never touched.

use super::statement_summary::{BindableStmt, StmtExecInfo, StmtSummaryByDigestMap};

/// Returns whether persistent statements summary v2 (`tidb_stmt_summary_enable_persistent`)
/// is enabled in the instance configuration.
// glue: shared persistent-mode check for stmtsummary v2 dispatch
pub fn is_persistent_enabled() -> bool {
    tidb_base::config::get_global_config()
        .instance
        .stmt_summary_enable_persistent
}

/// Add wraps `GlobalStmtSummary.Add` and `stmtsummary.StmtSummaryByDigestMap.AddStatement`.
// go: Add L2 (GlobalStmtSummary persistent v2 is deferred to D14.3; never touches v1 map when persistent mode is enabled)
pub fn add(stmt_exec_info: &StmtExecInfo<'_>) {
    if is_persistent_enabled() {
        return;
    }
    StmtSummaryByDigestMap.add_statement(stmt_exec_info);
}

/// Enabled wraps `GlobalStmtSummary.Enabled` and `stmtsummary.StmtSummaryByDigestMap.Enabled`.
// go: Enabled L2 (GlobalStmtSummary persistent v2 is deferred to D14.3; returns false when persistent mode is enabled)
pub fn enabled() -> bool {
    if is_persistent_enabled() {
        return false;
    }
    super::enabled()
}

/// EnabledInternal wraps `GlobalStmtSummary.EnableInternalQuery` and
/// `stmtsummary.StmtSummaryByDigestMap.EnabledInternal`.
// go: EnabledInternal L2 (GlobalStmtSummary persistent v2 is deferred to D14.3; returns false when persistent mode is enabled)
pub fn enabled_internal() -> bool {
    if is_persistent_enabled() {
        return false;
    }
    super::enabled_internal()
}

/// GetMoreThanCntBindableStmt wraps `GlobalStmtSummary` and v1
/// `StmtSummaryByDigestMap.GetMoreThanCntBindableStmt` (`D13.2` Slice 6).
// go: GetMoreThanCntBindableStmt L2 (GlobalStmtSummary persistent v2 is deferred to D14.3; returns empty when persistent mode is enabled)
pub fn get_more_than_cnt_bindable_stmt(cnt: i64) -> Vec<BindableStmt> {
    if is_persistent_enabled() {
        return Vec::new();
    }
    StmtSummaryByDigestMap.get_more_than_cnt_bindable_stmt(cnt)
}
