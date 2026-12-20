//! Port of Go TiDB v8.5.8 slow log, statements summary and Top SQL (block D14.2).
//!
//! So far the part the plan digest needs (tidb-rs issue 854, specs/D14.2-stmtsummary
//! spec §1): the plan codec's normalization ([`plancodec`]); the in-memory statements
//! summary ([`stmtsummary`], spec §3); and the plan encoding of the slow log and the
//! statements summary (spec §5): the plan codec's encoder and decoder, over the Snappy
//! block format ([`snappy`], a port of the Go module `github.com/golang/snappy`), and the
//! serialized binary plan ([`tipb_explain`], `tipb.ExplainData` as Go's gogoproto writes it).

pub mod plancodec;
pub mod snappy;
pub mod stmtsummary;
pub mod tipb_explain;
pub mod topsql;

/// Serializes crate tests that toggle the process-global `tidb_sessionctx::topsql_state::TopSQLEnable`.
#[cfg(test)]
pub(crate) static TOPSQL_STATE_TEST_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
