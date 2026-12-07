//! Port of Go TiDB v8.5.8 slow log, statements summary and Top SQL (block D14.2).
//!
//! So far only the part the plan digest needs (tidb-rs issue 854, specs/D14.2-stmtsummary
//! spec §1): the plan codec's normalization ([`plancodec`]).

pub mod plancodec;
