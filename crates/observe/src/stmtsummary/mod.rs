//! go-file: pkg/util/stmtsummary (v1, the in-memory statements summary)
//!
//! The statements summary of `information_schema.STATEMENTS_SUMMARY` /
//! `STATEMENTS_SUMMARY_HISTORY` (the D14.2 statements-summary part, specs/D14.2-stmtsummary
//! spec §3 & §7.4). Persistent v2 (`tidb_stmt_summary_enable_persistent`, off by default) is
//! deferred to `D14.3` (Owner ruling V2-A); [`v2`] holds the Go `stmtsummaryv2` dispatch
//! wrappers so v1 stays a faithful L1 port.

pub mod evicted;
pub mod reader;
pub mod statement_summary;
pub mod v2;

pub use reader::{
    StmtSummaryChecker, StmtSummaryReader, convert_empty_to_nil, new_stmt_summary_checker,
    new_stmt_summary_reader,
};
pub use statement_summary::{
    BindableStmt, ClusterStmtSummaryRow, StmtDigestKey, StmtExecInfo, StmtExecLazyInfo,
    StmtSummaryByDigestMap, avg_float, avg_int, enabled, enabled_internal, format_backoff_types,
    format_sql, get_bindable_stmt_from_cluster,
};

/// Serializes the tests that change the process-wide options.
#[cfg(test)]
pub(crate) static OPTS_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
