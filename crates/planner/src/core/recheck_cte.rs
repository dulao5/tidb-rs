//! go-file: pkg/planner/core/recheck_cte.go
//!
//! `RecheckCTE` fills the `IsOuterMostCTE` field for CTEs before logical optimization.

use std::collections::HashSet;

use crate::arena::{PlanArena, PlanId};
use crate::logicalop::LogicalCTE;

/// `RecheckCTE` fills the `IsOuterMostCTE` field for CTEs.
/// It checks whether the CTE is referenced only by the main query or not.
// go: RecheckCTE L1
pub fn recheck_cte(arena: &PlanArena, p: PlanId) {
    let mut visited = HashSet::new();
    find_ctes(arena, p, &mut visited, true);
}

// go: findCTEs L1
fn find_ctes(arena: &PlanArena, p: PlanId, visited: &mut HashSet<isize>, is_root_tree: bool) {
    if let Some(cte_reader) = arena.downcast_ref::<LogicalCTE>(p) {
        let (seed_lp, recur_lp) = {
            let mut cte = cte_reader.cte.lock();
            if !is_root_tree {
                // Set it to false since it's referenced by other CTEs.
                cte.is_outer_most_cte = false;
            }
            if !visited.insert(cte.id_for_storage) {
                return;
            }
            // Set it when we meet it first time.
            cte.is_outer_most_cte = is_root_tree;
            (cte.seed_part_logical_plan, cte.recursive_part_logical_plan)
        };
        find_ctes(arena, seed_lp, visited, false);
        if let Some(recur) = recur_lp {
            find_ctes(arena, recur, visited, false);
        }
        return;
    }
    for &child in arena.get(p).children() {
        find_ctes(arena, child, visited, is_root_tree);
    }
}
