//! Port of Go TiDB v8.5.8 slow log, statements summary and Top SQL (block D14.2).
//!
//! So far the part the plan digest needs (tidb-rs issue 854, specs/D14.2-stmtsummary
//! spec §1): the plan codec's normalization ([`plancodec`]); and the in-memory statements
//! summary ([`stmtsummary`], spec §3).

pub mod plancodec;
pub mod stmtsummary;
