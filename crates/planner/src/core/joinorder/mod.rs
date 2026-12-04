//! Go package `pkg/planner/core/joinorder`: the join reorder framework that v8.5.8 runs when
//! `tidb_opt_enable_advanced_join_reorder` is ON (the default): join group extraction, the
//! CD-C conflict detector and the greedy / DP enumerators (block D09.10, join reorder; spec
//! `specs/D09.10-join-reorder/spec.md`).

pub mod conflict_detector;
pub mod join_order;
pub mod util;

pub use join_order::optimize;
