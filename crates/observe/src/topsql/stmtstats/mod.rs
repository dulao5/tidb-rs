//! Per-session statement statistics, 1s background aggregator, and per-TiKV `KvExecCounter`
//! (`pkg/util/topsql/stmtstats`, 30/30 Go functions).

pub mod aggregator;
pub mod kv_exec_count;
#[allow(clippy::module_inception)]
pub mod stmtstats;

pub use aggregator::{
    Aggregator, Collector, MAX_STMT_STATS_SIZE, close_aggregator, close_aggregator_async,
    register_collector, setup_aggregator, setup_aggregator_on, unregister_collector,
};
pub use kv_exec_count::KvExecCounter;
pub use stmtstats::{
    BinaryDigest, KvStatementStatsItem, SQLPlanDigest, StatementObserver, StatementStats,
    StatementStatsItem, StatementStatsMap, create_statement_stats, new_kv_statement_stats_item,
    new_statement_stats_item,
};

#[cfg(test)]
mod tests;
