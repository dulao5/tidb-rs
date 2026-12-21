//! Go package `pkg/util/hint` (block D13.3, the hint layer of the optimizer driver).
//!
//! `StmtHints` and its data-only methods live in `tidb_sessionctx::hint` (the statement
//! context embeds them); this module re-exports them and holds the hint parsing and query
//! block routing the planner calls.

#[allow(clippy::module_inception)]
pub mod hint;
pub mod hint_processor;
pub mod hint_query_block;

pub use hint::{
    HintIgnorePlanCache, HintTable, HintedIndex, HintedTable, IndexJoinHints, PlanHints,
    TableOptimizerHint, collect_unmatched_hint_warnings, parse_plan_hints, parse_stmt_hints,
    remove_duplicated_hints,
};
pub use hint_processor::{
    HintsSet, NodeType, bind_hint, check_binding_from_history_complete, collect_hint,
    extract_table_hints_from_stmt_node, parse_hints_set, restore_index_hint,
    restore_optimizer_hints, restore_table_optimizer_hint,
};
pub use hint_query_block::{
    HintAddr, HintWarnHandler, QBHintBuildState, QBHintHandler, generate_qb_name,
    new_qb_hint_handler,
};
pub use tidb_sessionctx::hint::StmtHints;
