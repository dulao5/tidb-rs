//! Port of Go TiDB v8.5.8 `pkg/planner/funcdep` (functional dependency graph, block D09.13 /
//! D09.14 funcdep spec `specs/D09.14-funcdep/spec.md`).

pub mod fd_graph;

pub use fd_graph::{ArgOpts, FDSet, find_common_equiv_classes};
