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
    HintIgnorePlanCache, HintedIndex, HintedTable, IndexJoinHints, PlanHints,
    collect_unmatched_hint_warnings, parse_plan_hints, parse_stmt_hints,
};
pub use hint_processor::{extract_table_hints_from_stmt_node, restore_table_optimizer_hint};
pub use hint_query_block::{
    HintAddr, HintWarnHandler, QBHintBuildState, QBHintHandler, new_qb_hint_handler,
};
pub use tidb_sessionctx::hint::StmtHints;
