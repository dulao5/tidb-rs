//! go-file: pkg/util/stmtsummary (v1, the in-memory statements summary)
//!
//! The statements summary of `information_schema.STATEMENTS_SUMMARY` /
//! `STATEMENTS_SUMMARY_HISTORY` (the D14.2 statements-summary part, specs/D14.2-stmtsummary
//! spec §3). v2 (`tidb_stmt_summary_enable_persistent`, off by default) is not ported: with it
//! off, Go's `stmtsummaryv2.Add` falls back to this map.

pub mod evicted;
pub mod reader;
pub mod statement_summary;

pub use reader::{
    StmtSummaryChecker, StmtSummaryReader, convert_empty_to_nil, new_stmt_summary_checker,
    new_stmt_summary_reader,
};
pub use statement_summary::{
    StmtDigestKey, StmtExecInfo, StmtExecLazyInfo, StmtSummaryByDigestMap, avg_float, avg_int,
    enabled, enabled_internal, format_backoff_types, format_sql,
};

/// Serializes the tests that change the process-wide options.
#[cfg(test)]
pub(crate) static OPTS_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
