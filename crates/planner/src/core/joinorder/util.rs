//! go-file: pkg/planner/core/joinorder/util.go
//!
//! LEADING hint helpers and the join method hints of the join reorder (block D09.10, join
//! reorder; spec `specs/D09.10-join-reorder/spec.md` §4.4, §4.5).
//!
//! - `ast.LeadingList.Items` is the typed [`LeadingItem`] (a table or a nested list), so the
//!   `default:` branch of `BuildLeadingTreeFromList` (an unexpected element type, which Go's
//!   parser never produces) has no Rust counterpart and the `warn` callback is not taken
//!   (spec §8 item 3).
//! - `SessionVars.PlannerSelectBlockAsName` (the derived tables' query block names, D13.3) is
//!   not on the Rust session vars: where Go reads it for a vertex that may be a derived table
//!   (query block offset > 1) this returns `blocked-by:D13.3` (spec §4.5).

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked;

use crate::arena::PlanId;
use crate::hint::hint::{HintTable, LeadingItem, LeadingList, PlanHints};
use crate::logicalop::LogicalJoin;
use crate::planctx::PlanCtx;
use crate::util::misc::extract_table_alias;

/// JoinMethodHint records the join method hint for a vertex.
#[derive(Clone, Debug, Default)]
pub struct JoinMethodHint {
    pub prefer_join_method: u64,
    pub hint_info: Option<Arc<PlanHints>>,
}

/// CheckAndGenerateLeadingHint used to check and generate the valid leading hint.
/// We are allowed to use at most one leading hint in a join group. When more than one,
/// all leading hints in the current join group will be invalid.
/// For example: select /*+ leading(t3) */ * from (select /*+ leading(t1) */ t2.b from t1 join t2 on t1.a=t2.a) t4 join t3 on t4.b=t3.b
/// The Join Group {t1, t2, t3} contains two leading hints includes leading(t3) and leading(t1).
/// Although they are in different query blocks, they are conflicting.
/// In addition, the table alias 't4' cannot be recognized because of the join group.
// go: CheckAndGenerateLeadingHint L1
pub fn check_and_generate_leading_hint(
    hint_info: &[Arc<PlanHints>],
) -> (Option<Arc<PlanHints>>, bool) {
    let leading_hint_num = hint_info.len();
    let mut leading_hint_info = None;
    let mut has_diff_leading_hint = false;
    if leading_hint_num > 0 {
        leading_hint_info = Some(Arc::clone(&hint_info[0]));
        // One join group has one leading hint at most. Check whether there are different join order hints.
        for i in 1..leading_hint_num {
            if !Arc::ptr_eq(&hint_info[i], &hint_info[i - 1]) {
                has_diff_leading_hint = true;
                break;
            }
        }
        if has_diff_leading_hint {
            leading_hint_info = None;
        }
    }
    (leading_hint_info, has_diff_leading_hint)
}

/// LeadingTreeFinder finds a node by hint and removes it from the available slice
/// (`(node, remaining, ok)`; the node is `None` when not found).
pub type LeadingTreeFinder<'f, S, T> =
    &'f dyn Fn(&mut S, Vec<T>, &HintTable) -> Result<(Option<T>, Vec<T>, bool), Error>;

/// LeadingTreeJoiner joins two nodes in the leading tree (`(joined, ok)`).
pub type LeadingTreeJoiner<'f, S, T> = &'f dyn Fn(&mut S, T, T) -> Result<(Option<T>, bool), Error>;

/// BuildLeadingTreeFromList recursively constructs a LEADING join order tree.
/// the `leadingList` argument is derived from a LEADING hint in SQL, e.g.:
///
/// ```text
/// /*+ LEADING(t1, (t2, t3), (t4, (t5, t6, t7))) */
/// ```
///
/// and it is parsed into a nested structure of `LeadingList` and `HintTable`.
///
/// The callbacks share the caller's state `s` (Go's closures capture it); the result is
/// `(tree, remaining, ok)`, where `remaining` is `availableGroups` when not ok.
// go: BuildLeadingTreeFromList L2 (typed items: the default branch and its warn callback are unreachable, spec §4.4; callbacks take the caller's state)
pub fn build_leading_tree_from_list<S, T: Clone>(
    s: &mut S,
    leading_list: Option<&LeadingList>,
    available_groups: Vec<T>,
    find_and_remove_by_hint: LeadingTreeFinder<'_, S, T>,
    check_and_join: LeadingTreeJoiner<'_, S, T>,
) -> Result<(Option<T>, Vec<T>, bool), Error> {
    let Some(leading_list) = leading_list.filter(|l| !l.items.is_empty()) else {
        return Ok((None, available_groups, false));
    };

    let mut current_join: Option<T> = None;
    let mut remaining_groups = available_groups.clone();

    for (i, item) in leading_list.items.iter().enumerate() {
        match item {
            LeadingItem::Table(element) => {
                let (table_node, rest, ok) = find_and_remove_by_hint(s, remaining_groups, element)?;
                remaining_groups = rest;
                if !ok {
                    return Ok((None, available_groups, false));
                }
                let table_node = table_node.expect("found node");

                if i == 0 {
                    current_join = Some(table_node);
                } else {
                    let (joined, ok) =
                        check_and_join(s, current_join.take().expect("current join"), table_node)?;
                    if !ok {
                        return Ok((None, available_groups, false));
                    }
                    current_join = joined;
                }
            }
            LeadingItem::List(element) => {
                let (nested_join, rest, ok) = build_leading_tree_from_list(
                    s,
                    Some(element),
                    remaining_groups,
                    find_and_remove_by_hint,
                    check_and_join,
                )?;
                remaining_groups = rest;
                if !ok {
                    return Ok((None, available_groups, false));
                }
                let nested_join = nested_join.expect("nested join");

                if i == 0 {
                    current_join = Some(nested_join);
                } else {
                    let (joined, ok) =
                        check_and_join(s, current_join.take().expect("current join"), nested_join)?;
                    if !ok {
                        return Ok((None, available_groups, false));
                    }
                    current_join = joined;
                }
            }
        }
    }

    Ok((current_join, remaining_groups, true))
}

/// FindAndRemovePlanByAstHint find the plan in `plans` that matches `ast.HintTable` and remove that plan, returning the new slice.
/// Matching rules:
///  1. Match by regular table name (db/table/*)
///  2. Match by query-block alias (subquery name, e.g., tx)
///  3. If multiple join groups belong to the same block alias, mark as ambiguous and skip (consistent with old logic)
///
/// Step 2 reads `PlannerSelectBlockAsName`, which the Rust session vars lack: a plan whose
/// query block offset is > 1 (a possible derived table) returns `blocked-by:D13.3` there
/// (spec §4.5).
// go: FindAndRemovePlanByAstHint L2 (step 2 returns blocked where Go reads PlannerSelectBlockAsName, spec §4.5)
pub fn find_and_remove_plan_by_ast_hint<T: Clone>(
    ctx: &PlanCtx<'_>,
    mut plans: Vec<T>,
    ast_tbl: &HintTable,
    get_plan: &dyn Fn(&T) -> PlanId,
) -> Result<(Option<T>, Vec<T>, bool), Error> {
    // Step 1: Direct match by table name
    for i in 0..plans.len() {
        let plan = ctx.arena.get(get_plan(&plans[i]));
        let table_alias = extract_table_alias(
            plan,
            &ctx.arena,
            plan.query_block_offset(),
            &ctx.vars.current_db,
        );
        if let Some(table_alias) = table_alias {
            // Match db/table (supports astTbl.DBName == "*")
            let db_match = ast_tbl.db_name.l.is_empty()
                || ast_tbl.db_name.l == table_alias.db_name.l
                || ast_tbl.db_name.l == "*";
            let table_match = ast_tbl.table_name.l == table_alias.tbl_name.l;

            // Match query block names
            // Use SelectOffset to match query blocks
            let mut qb_match = true;
            if !ast_tbl.qb_name.l.is_empty() {
                let expected_offset = extract_select_offset(&ast_tbl.qb_name.l);
                if expected_offset > 0 {
                    qb_match = table_alias.select_offset == expected_offset;
                } else {
                    // If QBName cannot be parsed, ignore the QB match.
                    qb_match = true;
                }
            }
            if db_match && table_match && qb_match {
                let join_group = plans.remove(i);
                return Ok((Some(join_group), plans, true));
            }
        }
    }

    // Step 2: Match by query-block alias (subquery name)
    // Only execute this step if no direct table name match was found
    for t in &plans {
        let block_offset = ctx.arena.get(get_plan(t)).query_block_offset();
        if block_offset > 1 {
            // glue: blocked-by:D13.3 (FindAndRemovePlanByAstHint step 2 reads SessionVars.PlannerSelectBlockAsName, the derived tables' query block names)
            return Err(blocked(
                "D13.3",
                "FindAndRemovePlanByAstHint: the derived tables' query block names (PlannerSelectBlockAsName)",
            ));
        }
    }

    Ok((None, plans, false))
}

/// extract the number x from 'sel_x'
// go: extractSelectOffset L1
fn extract_select_offset(qb_name: &str) -> isize {
    if let Some(rest) = qb_name.strip_prefix("sel_") {
        let (offset, err) = tidb_base::gostd::strconv::atoi(rest.as_bytes());
        if err.is_ok() {
            return offset as isize;
        }
    }
    -1
}

/// IsDerivedTableInLeadingHint checks if a plan node represents a derived table (subquery)
/// that is explicitly referenced in the LEADING hint.
///
/// Go reads `PlannerSelectBlockAsName` for a plan whose query block offset is > 1; the Rust
/// session vars lack it, so that case returns `blocked-by:D13.3` (spec §4.5).
// go: IsDerivedTableInLeadingHint L2 (blocked where Go reads PlannerSelectBlockAsName, spec §4.5)
pub fn is_derived_table_in_leading_hint(
    ctx: &PlanCtx<'_>,
    p: PlanId,
    leading_hint: Option<&PlanHints>,
) -> Result<bool, Error> {
    let Some(leading_hint) = leading_hint else {
        return Ok(false);
    };
    if leading_hint.leading_list.is_none() {
        return Ok(false);
    }

    // Get the block offset of this plan node
    let block_offset = ctx.arena.get(p).query_block_offset();

    // Only blockOffset values in [2, len(queryBlockNames)-1] can represent
    // subqueries / derived tables. Offsets 0 and 1 are typically main query
    // or CTE, and offsets beyond the end of queryBlockNames are invalid.
    if block_offset <= 1 {
        return Ok(false);
    }

    // glue: blocked-by:D13.3 (IsDerivedTableInLeadingHint reads SessionVars.PlannerSelectBlockAsName, the derived tables' query block names)
    Err(blocked(
        "D13.3",
        "IsDerivedTableInLeadingHint: the derived tables' query block names (PlannerSelectBlockAsName)",
    ))
}

/// containsTableInLeadingList recursively searches for a table name in the LEADING hint structure
// go: containsTableInLeadingList L1
pub fn contains_table_in_leading_list(
    leading_list: Option<&LeadingList>,
    db_name: &str,
    table_name: &str,
) -> bool {
    let Some(leading_list) = leading_list else {
        return false;
    };

    for item in &leading_list.items {
        match item {
            LeadingItem::Table(element) => {
                // Direct table reference in LEADING hint
                let db_match = element.db_name.l.is_empty()
                    || element.db_name.l == db_name
                    || element.db_name.l == "*";
                let table_match = element.table_name.l == table_name;
                if db_match && table_match {
                    return true;
                }
            }
            LeadingItem::List(element) => {
                // Nested structure, recursively check
                if contains_table_in_leading_list(Some(element), db_name, table_name) {
                    return true;
                }
            }
        }
    }

    false
}

/// SetNewJoinWithHint sets the join method hint for the join node. The children are set on
/// `new_join` (not yet in the arena); their plan ids are read from the arena.
// go: SetNewJoinWithHint L1 [M-PLAN]
pub fn set_new_join_with_hint(
    ctx: &PlanCtx<'_>,
    new_join: &mut LogicalJoin,
    vertex_hints: &HashMap<i32, JoinMethodHint>,
) {
    use crate::base::LogicalPlan as _;
    let l_child = ctx.arena.get(new_join.children()[0]).id();
    let r_child = ctx.arena.get(new_join.children()[1]).id();
    if let Some(join_method_hint) = vertex_hints.get(&l_child) {
        new_join.left_prefer_join_type = join_method_hint.prefer_join_method;
        new_join.hint_info = join_method_hint.hint_info.clone();
    }
    if let Some(join_method_hint) = vertex_hints.get(&r_child) {
        new_join.right_prefer_join_type = join_method_hint.prefer_join_method;
        new_join.hint_info = join_method_hint.hint_info.clone();
    }
    new_join.set_preferred_join_type(ctx);
}
