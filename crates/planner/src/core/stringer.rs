//! go-file: pkg/planner/core/stringer.go
//!
//! Plan FD stringer (`FDToString` / `fdToString`).

use crate::arena::{PlanArena, PlanId};
use crate::base::LogicalKind;

/// FDToString explains fd transfer over a Plan, returns description string.
// go: FDToString L1 [M-PLAN]
pub fn fd_to_string(arena: &PlanArena, p: PlanId) -> String {
    let (mut strs, _) = fd_to_string_impl(arena, p, Vec::new(), Vec::new());
    strs.reverse();
    strs.join(" >>> ")
}

// go: fdToString L1 [M-PLAN]
fn fd_to_string_impl(
    arena: &PlanArena,
    in_id: PlanId,
    mut strs: Vec<String>,
    mut idxs: Vec<isize>,
) -> (Vec<String>, Vec<isize>) {
    let node = arena.get(in_id);
    let fd_str = node
        .fds()
        .map(std::string::ToString::to_string)
        .unwrap_or_default();
    match node.kind() {
        LogicalKind::Projection | LogicalKind::Aggregation => {
            strs.push(format!("{{{fd_str}}}"));
            for &child in node.children() {
                (strs, idxs) = fd_to_string_impl(arena, child, strs, idxs);
            }
        }
        LogicalKind::DataSource
        | LogicalKind::Apply
        | LogicalKind::Join
        | LogicalKind::UnionAll => {
            strs.push(format!("{{{fd_str}}}"));
        }
        _ => {}
    }
    (strs, idxs)
}
