//! Port of Go TiDB v8.5.8 `pkg/planner/funcdep` (functional dependency graph, block D09.13 /
//! D09.14 funcdep spec `specs/D09.14-funcdep/spec.md`).
//!
//! Unit tests in `fd_graph.rs` cover the upstream `fd_graph_test.go` cases and targeted edge
//! cases; comprehensive differential and mutation coverage against Go TiDB v8.5.8 lives in
//! `crates/planner/tests/govec_funcdep.rs`.

#[cfg(test)]
mod extract_fd_tests;
pub mod fd_graph;
#[cfg(test)]
mod ofgb_tests;

pub use fd_graph::{ArgOpts, FDSet, find_common_equiv_classes};
