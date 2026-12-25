//! go-file: pkg/util/hint/hint.go
//!
//! The hint parsing of the planner (block D13.3, the hint layer of the optimizer driver):
//! `ParseStmtHints`, `ParsePlanHints`, `CollectUnmatchedHintWarnings`, `Restore2*Hint`,
//! and the `PlanHints` lookups. `StmtHints` itself lives in `tidb_sessionctx::hint`
//! (the statement context embeds it).

/// TiDBMergeJoin is hint enforce merge join.
#[allow(non_upper_case_globals)]
pub const TiDBMergeJoin: &str = "tidb_smj";
/// HintSMJ is hint enforce merge join.
#[allow(non_upper_case_globals)]
pub const HintSMJ: &str = "merge_join";
/// HintNoMergeJoin is the hint to enforce the query not to use merge join.
#[allow(non_upper_case_globals)]
pub const HintNoMergeJoin: &str = "no_merge_join";
/// TiDBBroadCastJoin indicates applying broadcast join by force.
#[allow(non_upper_case_globals)]
pub const TiDBBroadCastJoin: &str = "tidb_bcj";
/// HintBCJ indicates applying broadcast join by force.
#[allow(non_upper_case_globals)]
pub const HintBCJ: &str = "broadcast_join";
/// HintShuffleJoin indicates applying shuffle join by force.
#[allow(non_upper_case_globals)]
pub const HintShuffleJoin: &str = "shuffle_join";
/// HintStraightJoin causes TiDB to join tables in the order in which they appear in the FROM clause.
#[allow(non_upper_case_globals)]
pub const HintStraightJoin: &str = "straight_join";
/// HintLeading specifies the set of tables to be used as the prefix in the execution plan.
#[allow(non_upper_case_globals)]
pub const HintLeading: &str = "leading";
/// TiDBIndexNestedLoopJoin is hint enforce index nested loop join.
#[allow(non_upper_case_globals)]
pub const TiDBIndexNestedLoopJoin: &str = "tidb_inlj";
/// HintINLJ is hint enforce index nested loop join.
#[allow(non_upper_case_globals)]
pub const HintINLJ: &str = "inl_join";
/// HintINLHJ is hint enforce index nested loop hash join.
#[allow(non_upper_case_globals)]
pub const HintINLHJ: &str = "inl_hash_join";
/// Deprecated: HintINLMJ is hint enforce index nested loop merge join.
#[allow(non_upper_case_globals)]
pub const HintINLMJ: &str = "inl_merge_join";
/// HintNoIndexJoin is the hint to enforce the query not to use index join.
#[allow(non_upper_case_globals)]
pub const HintNoIndexJoin: &str = "no_index_join";
/// HintNoIndexHashJoin is the hint to enforce the query not to use index hash join.
#[allow(non_upper_case_globals)]
pub const HintNoIndexHashJoin: &str = "no_index_hash_join";
/// HintNoIndexMergeJoin is the hint to enforce the query not to use index merge join.
#[allow(non_upper_case_globals)]
pub const HintNoIndexMergeJoin: &str = "no_index_merge_join";
/// TiDBHashJoin is hint enforce hash join.
#[allow(non_upper_case_globals)]
pub const TiDBHashJoin: &str = "tidb_hj";
/// HintNoHashJoin is the hint to enforce the query not to use hash join.
#[allow(non_upper_case_globals)]
pub const HintNoHashJoin: &str = "no_hash_join";
/// HintHJ is hint enforce hash join.
#[allow(non_upper_case_globals)]
pub const HintHJ: &str = "hash_join";
/// HintHashJoinBuild is hint enforce hash join's build side.
#[allow(non_upper_case_globals)]
pub const HintHashJoinBuild: &str = "hash_join_build";
/// HintHashJoinProbe is hint enforce hash join's probe side.
#[allow(non_upper_case_globals)]
pub const HintHashJoinProbe: &str = "hash_join_probe";
/// HintHashAgg is hint enforce hash aggregation.
#[allow(non_upper_case_globals)]
pub const HintHashAgg: &str = "hash_agg";
/// HintStreamAgg is hint enforce stream aggregation.
#[allow(non_upper_case_globals)]
pub const HintStreamAgg: &str = "stream_agg";
/// HintMPP1PhaseAgg enforces the optimizer to use the mpp-1phase aggregation.
#[allow(non_upper_case_globals)]
pub const HintMPP1PhaseAgg: &str = "mpp_1phase_agg";
/// HintMPP2PhaseAgg enforces the optimizer to use the mpp-2phase aggregation.
#[allow(non_upper_case_globals)]
pub const HintMPP2PhaseAgg: &str = "mpp_2phase_agg";
/// HintUseIndex is hint enforce using some indexes.
#[allow(non_upper_case_globals)]
pub const HintUseIndex: &str = "use_index";
/// HintIgnoreIndex is hint enforce ignoring some indexes.
#[allow(non_upper_case_globals)]
pub const HintIgnoreIndex: &str = "ignore_index";
/// HintForceIndex makes optimizer use this index even if a table scan looks cheaper.
#[allow(non_upper_case_globals)]
pub const HintForceIndex: &str = "force_index";
/// HintOrderIndex is hint enforce using some indexes and keep the index's order.
#[allow(non_upper_case_globals)]
pub const HintOrderIndex: &str = "order_index";
/// HintNoOrderIndex is hint enforce using some indexes and not keep the index's order.
#[allow(non_upper_case_globals)]
pub const HintNoOrderIndex: &str = "no_order_index";
/// HintIndexLookUpPushDown is hint to enforce index lookup push down.
#[allow(non_upper_case_globals)]
pub const HintIndexLookUpPushDown: &str = "index_lookup_pushdown";
/// HintNoIndexLookUpPushDown is hint enforce not using index lookup push down.
#[allow(non_upper_case_globals)]
pub const HintNoIndexLookUpPushDown: &str = "no_index_lookup_pushdown";
/// HintAggToCop is hint enforce pushing aggregation to coprocessor.
#[allow(non_upper_case_globals)]
pub const HintAggToCop: &str = "agg_to_cop";
/// HintReadFromStorage is hint enforce some tables read from specific type of storage.
#[allow(non_upper_case_globals)]
pub const HintReadFromStorage: &str = "read_from_storage";
/// HintTiFlash is a label representing the tiflash storage type.
#[allow(non_upper_case_globals)]
pub const HintTiFlash: &str = "tiflash";
/// HintTiKV is a label representing the tikv storage type.
#[allow(non_upper_case_globals)]
pub const HintTiKV: &str = "tikv";
/// HintIndexMerge is a hint to enforce using some indexes at the same time.
#[allow(non_upper_case_globals)]
pub const HintIndexMerge: &str = "use_index_merge";
/// HintTimeRange is a hint to specify the time range for metrics summary tables.
#[allow(non_upper_case_globals)]
pub const HintTimeRange: &str = "time_range";
/// HintIgnorePlanCache is a hint to enforce ignoring plan cache.
#[allow(non_upper_case_globals)]
pub const HintIgnorePlanCache: &str = "ignore_plan_cache";
/// HintLimitToCop is a hint enforce pushing limit or topn to coprocessor.
#[allow(non_upper_case_globals)]
pub const HintLimitToCop: &str = "limit_to_cop";
/// HintMerge is a hint which can switch turning inline for the CTE.
#[allow(non_upper_case_globals)]
pub const HintMerge: &str = "merge";
/// HintSemiJoinRewrite is a hint to force rewriting the semi join operator as much as possible.
#[allow(non_upper_case_globals)]
pub const HintSemiJoinRewrite: &str = "semi_join_rewrite";
/// HintNoDecorrelate indicates a LogicalApply not to be decorrelated.
#[allow(non_upper_case_globals)]
pub const HintNoDecorrelate: &str = "no_decorrelate";
/// HintMemoryQuota sets the memory limit for a query.
#[allow(non_upper_case_globals)]
pub const HintMemoryQuota: &str = "memory_quota";
/// HintUseToja is a hint to optimize `in (select ...)` subquery into `join`.
#[allow(non_upper_case_globals)]
pub const HintUseToja: &str = "use_toja";
/// HintNoIndexMerge is a hint to disable index merge.
#[allow(non_upper_case_globals)]
pub const HintNoIndexMerge: &str = "no_index_merge";
/// HintMaxExecutionTime specifies the max allowed execution time in milliseconds.
#[allow(non_upper_case_globals)]
pub const HintMaxExecutionTime: &str = "max_execution_time";
/// HintWriteSlowLog is a SQL hint used to explicitly trigger writing a statement into the slow log.
#[allow(non_upper_case_globals)]
pub const HintWriteSlowLog: &str = "write_slow_log";
/// HintFlagSemiJoinRewrite corresponds to HintSemiJoinRewrite (Go `iota = 47`).
#[allow(non_upper_case_globals)]
pub const HintFlagSemiJoinRewrite: u64 = 1 << 47;
/// HintFlagNoDecorrelate corresponds to HintNoDecorrelate (Go `iota = 48`).
#[allow(non_upper_case_globals)]
pub const HintFlagNoDecorrelate: u64 = 1 << 48;

// The join preference bits of `hint.go`'s `iota` block (`uint`, M-INT: u64), in Go's order;
// PreferHashAgg / PreferStreamAgg below continue the same block (1 << 25, 1 << 26).
/// PreferINLJ indicates that the optimizer prefers to use index nested loop join.
#[allow(non_upper_case_globals)]
pub const PreferINLJ: u64 = 1 << 0;
/// PreferINLHJ indicates that the optimizer prefers to use index nested loop hash join.
#[allow(non_upper_case_globals)]
pub const PreferINLHJ: u64 = 1 << 1;
/// PreferINLMJ indicates that the optimizer prefers to use index nested loop merge join.
#[allow(non_upper_case_globals)]
pub const PreferINLMJ: u64 = 1 << 2;
/// PreferHJBuild indicates that the optimizer prefers to use hash join.
#[allow(non_upper_case_globals)]
pub const PreferHJBuild: u64 = 1 << 3;
/// PreferHJProbe indicates that the optimizer prefers to use hash join.
#[allow(non_upper_case_globals)]
pub const PreferHJProbe: u64 = 1 << 4;
/// PreferHashJoin indicates that the optimizer prefers to use hash join.
#[allow(non_upper_case_globals)]
pub const PreferHashJoin: u64 = 1 << 5;
/// PreferNoHashJoin indicates that the optimizer prefers not to use hash join.
#[allow(non_upper_case_globals)]
pub const PreferNoHashJoin: u64 = 1 << 6;
/// PreferMergeJoin indicates that the optimizer prefers to use merge join.
#[allow(non_upper_case_globals)]
pub const PreferMergeJoin: u64 = 1 << 7;
/// PreferNoMergeJoin indicates that the optimizer prefers not to use merge join.
#[allow(non_upper_case_globals)]
pub const PreferNoMergeJoin: u64 = 1 << 8;
/// PreferNoIndexJoin indicates that the optimizer prefers not to use index join.
#[allow(non_upper_case_globals)]
pub const PreferNoIndexJoin: u64 = 1 << 9;
/// PreferNoIndexHashJoin indicates that the optimizer prefers not to use index hash join.
#[allow(non_upper_case_globals)]
pub const PreferNoIndexHashJoin: u64 = 1 << 10;
/// PreferNoIndexMergeJoin indicates that the optimizer prefers not to use index merge join.
#[allow(non_upper_case_globals)]
pub const PreferNoIndexMergeJoin: u64 = 1 << 11;
/// PreferBCJoin indicates that the optimizer prefers to use broadcast join.
#[allow(non_upper_case_globals)]
pub const PreferBCJoin: u64 = 1 << 12;
/// PreferShuffleJoin indicates that the optimizer prefers to use shuffle join.
#[allow(non_upper_case_globals)]
pub const PreferShuffleJoin: u64 = 1 << 13;
/// PreferRewriteSemiJoin indicates that the optimizer prefers to rewrite semi join.
#[allow(non_upper_case_globals)]
pub const PreferRewriteSemiJoin: u64 = 1 << 14;
/// PreferLeftAsINLJInner indicates that the optimizer prefers to use left child as inner child of index nested loop join.
#[allow(non_upper_case_globals)]
pub const PreferLeftAsINLJInner: u64 = 1 << 15;
/// PreferRightAsINLJInner indicates that the optimizer prefers to use right child as inner child of index nested loop join.
#[allow(non_upper_case_globals)]
pub const PreferRightAsINLJInner: u64 = 1 << 16;
/// PreferLeftAsINLHJInner indicates that the optimizer prefers to use left child as inner child of index nested loop hash join.
#[allow(non_upper_case_globals)]
pub const PreferLeftAsINLHJInner: u64 = 1 << 17;
/// PreferRightAsINLHJInner indicates that the optimizer prefers to use right child as inner child of index nested loop hash join.
#[allow(non_upper_case_globals)]
pub const PreferRightAsINLHJInner: u64 = 1 << 18;
/// PreferLeftAsINLMJInner indicates that the optimizer prefers to use left child as inner child of index nested loop merge join.
#[allow(non_upper_case_globals)]
pub const PreferLeftAsINLMJInner: u64 = 1 << 19;
/// PreferRightAsINLMJInner indicates that the optimizer prefers to use right child as inner child of index nested loop merge join.
#[allow(non_upper_case_globals)]
pub const PreferRightAsINLMJInner: u64 = 1 << 20;
/// PreferLeftAsHJBuild indicates that the optimizer prefers to use left child as build child of hash join.
#[allow(non_upper_case_globals)]
pub const PreferLeftAsHJBuild: u64 = 1 << 21;
/// PreferRightAsHJBuild indicates that the optimizer prefers to use right child as build child of hash join.
#[allow(non_upper_case_globals)]
pub const PreferRightAsHJBuild: u64 = 1 << 22;
/// PreferLeftAsHJProbe indicates that the optimizer prefers to use left child as probe child of hash join.
#[allow(non_upper_case_globals)]
pub const PreferLeftAsHJProbe: u64 = 1 << 23;
/// PreferRightAsHJProbe indicates that the optimizer prefers to use right child as probe child of hash join.
#[allow(non_upper_case_globals)]
pub const PreferRightAsHJProbe: u64 = 1 << 24;

/// PreferHashAgg indicates that the optimizer prefers to use hash aggregation.
#[allow(non_upper_case_globals)]
pub const PreferHashAgg: u64 = 1 << 25;
/// PreferStreamAgg indicates that the optimizer prefers to use stream aggregation.
#[allow(non_upper_case_globals)]
pub const PreferStreamAgg: u64 = 1 << 26;
/// PreferMPP1PhaseAgg indicates that the optimizer prefers to use 1-phase aggregation.
#[allow(non_upper_case_globals)]
pub const PreferMPP1PhaseAgg: u64 = 1 << 27;
/// PreferMPP2PhaseAgg indicates that the optimizer prefers to use 2-phase aggregation.
#[allow(non_upper_case_globals)]
pub const PreferMPP2PhaseAgg: u64 = 1 << 28;

/// PreferTiKV indicates that the optimizer prefers to use TiKV layer.
#[allow(non_upper_case_globals)]
pub const PreferTiKV: isize = 1;
/// PreferTiFlash indicates that the optimizer prefers to use TiFlash layer.
#[allow(non_upper_case_globals)]
pub const PreferTiFlash: isize = 1 << 1;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tidb_base::dbterror::plannererrors::ErrWarnConflictingHint;
use tidb_base::{Error, errors, go_args};
use tidb_model::{IndexColumn, IndexInfo, StatePublic};
use tidb_parser::ast::{HintData, IndexHint, IndexHintScope, IndexHintType};
pub use tidb_parser::ast::{
    HintTable, HintTimeRange, LeadingItem, LeadingList, TableOptimizerHint,
};
use tidb_parser::model::{CIStr, IndexTypeHypo};
use tidb_parser::types::UnspecifiedLength;

use crate::hint::StmtHints;
use crate::hint::hint_processor::restore_table_optimizer_hint;
use crate::hint::hint_query_block::{HintWarnHandler, QBHintHandler};

/// Go's `hypoIndexChecker func(db, tbl, col pmodel.CIStr) (colOffset int, err error)`.
pub type HypoIndexChecker<'a> = &'a dyn Fn(&CIStr, &CIStr, &CIStr) -> Result<isize, Error>;

/// Go's `setVarHintChecker func(varName, hint string) (ok bool, warning error)`.
pub type SetVarHintChecker<'a> = &'a dyn Fn(&str, &str) -> (bool, Option<Error>);

/// ParseStmtHints parses statement hints.
///
/// `set_var_hint_checker` / `hypo_index_checker` are Go's function arguments (the planner's
/// `setVarHintChecker` / `hypoIndexChecker`). The second return value is Go's `offs` (the
/// offsets of the statement hints in `hints`).
// go: ParseStmtHints L1
#[allow(non_upper_case_globals)]
pub fn parse_stmt_hints(
    hints: &[&TableOptimizerHint],
    set_var_hint_checker: SetVarHintChecker<'_>,
    hypo_index_checker: HypoIndexChecker<'_>,
    current_db: &str,
    replica_read_follower: u8,
) -> (StmtHints, Vec<usize>, Vec<Error>) {
    let mut stmt_hints = StmtHints::default();
    let mut offs = Vec::new();
    let mut warns = Vec::new();
    if hints.is_empty() {
        return (stmt_hints, offs, warns);
    }

    let mut hint_offs: HashMap<&str, usize> = HashMap::with_capacity(hints.len());
    let mut force_nth_plan: Option<&TableOptimizerHint> = None;
    let (
        mut memory_quota_hint_cnt,
        mut use_toja_hint_cnt,
        mut use_cascades_hint_cnt,
        mut no_index_merge_hint_cnt,
        mut read_replica_hint_cnt,
        mut max_execution_time_cnt,
        mut force_nth_plan_cnt,
        mut straight_join_hint_cnt,
        mut resource_group_hint_cnt,
    ) = (0usize, 0, 0, 0, 0, 0, 0, 0, 0);
    let mut set_vars: HashMap<String, String> = HashMap::new();
    let mut set_vars_offs: Vec<usize> = Vec::with_capacity(hints.len());

    for (i, hint) in hints.iter().enumerate() {
        match hint.hint_name.l.as_str() {
            "memory_quota" => {
                hint_offs.insert(hint.hint_name.l.as_str(), i);
                memory_quota_hint_cnt += 1;
            }
            "resource_group" => {
                hint_offs.insert(hint.hint_name.l.as_str(), i);
                resource_group_hint_cnt += 1;
            }
            "use_toja" => {
                hint_offs.insert(hint.hint_name.l.as_str(), i);
                use_toja_hint_cnt += 1;
            }
            "use_cascades" => {
                hint_offs.insert(hint.hint_name.l.as_str(), i);
                use_cascades_hint_cnt += 1;
            }
            "no_index_merge" => {
                hint_offs.insert(hint.hint_name.l.as_str(), i);
                no_index_merge_hint_cnt += 1;
            }
            "read_consistent_replica" => {
                hint_offs.insert(hint.hint_name.l.as_str(), i);
                read_replica_hint_cnt += 1;
            }
            "max_execution_time" => {
                hint_offs.insert(hint.hint_name.l.as_str(), i);
                max_execution_time_cnt += 1;
            }
            "nth_plan" => {
                force_nth_plan_cnt += 1;
                force_nth_plan = Some(hint);
            }
            "straight_join" => {
                hint_offs.insert(hint.hint_name.l.as_str(), i);
                straight_join_hint_cnt += 1;
            }
            HintWriteSlowLog => {
                stmt_hints.write_slow_log = true;
            }
            "hypo_index" => {
                // Use Tables[0] as table, Tables[1] as index name, and Tables[2..] as column names.
                if hint.tables.len() < 3 {
                    warns.push(tidb_base::errors::new_no_stack_error(
                        "Invalid HYPO_INDEX hint, valid usage: HYPO_INDEX(tableName, indexName, cols...)",
                    ));
                    continue;
                }
                let db = if hint.tables[0].db_name.l.is_empty() {
                    current_db.to_owned()
                } else {
                    hint.tables[0].db_name.l.clone()
                };
                let tbl = &hint.tables[0].table_name;
                let idx = &hint.tables[1].table_name;
                let mut cols: Vec<IndexColumn> = Vec::with_capacity(hint.tables.len() - 2);
                let mut invalid = false;
                for col_tbl in &hint.tables[2..] {
                    match hypo_index_checker(&CIStr::new(&db), tbl, &col_tbl.table_name) {
                        Err(err) => {
                            invalid = true;
                            warns.push(tidb_base::errors::new_no_stack_error(format!(
                                "invalid HYPO_INDEX hint: {}",
                                err
                            )));
                            break;
                        }
                        Ok(offset) => {
                            cols.push(IndexColumn {
                                name: col_tbl.table_name.clone(),
                                offset,
                                length: UnspecifiedLength,
                                ..Default::default()
                            });
                        }
                    }
                }
                if invalid {
                    continue;
                }
                let idx_info = Arc::new(IndexInfo {
                    name: idx.clone(),
                    columns: Some(cols),
                    state: StatePublic,
                    tp: IndexTypeHypo,
                    ..Default::default()
                });
                stmt_hints.add_hypo_index(&db, &tbl.l, &idx.l, idx_info);
            }
            "set_var" => {
                let Some(HintData::SetVar(set_var_hint)) = &hint.hint_data else {
                    continue;
                };
                // Not all session variables are permitted for use with SET_VAR
                let (ok, warning) = set_var_hint_checker(&set_var_hint.var_name, &hint.hint_name.o);
                if let Some(w) = warning {
                    warns.push(w);
                }
                if !ok {
                    continue;
                }
                // If several hints with the same variable name appear in the same statement,
                // the first one is applied and the others are ignored with a warning.
                if set_vars.contains_key(&set_var_hint.var_name) {
                    let msg = format!(
                        "{}({}={})",
                        hint.hint_name.o, set_var_hint.var_name, set_var_hint.value
                    );
                    warns.push(ErrWarnConflictingHint.fast_gen_by_args(go_args![msg]));
                    continue;
                }
                set_vars.insert(set_var_hint.var_name.clone(), set_var_hint.value.clone());
                set_vars_offs.push(i);
            }
            _ => {}
        }
    }
    stmt_hints.original_table_hints = hints.iter().map(|h| (*h).clone()).collect();
    stmt_hints.set_vars = set_vars;

    // Handle MEMORY_QUOTA
    if memory_quota_hint_cnt != 0 {
        let memory_quota_hint = hints[hint_offs["memory_quota"]];
        let memory_quota = match memory_quota_hint.hint_data {
            Some(HintData::MemoryQuota(v)) => v,
            _ => 0,
        };
        if memory_quota_hint_cnt > 1 {
            warns.push(tidb_base::errors::new_no_stack_error(format!(
                "MEMORY_QUOTA() is defined more than once, only the last definition takes effect: MEMORY_QUOTA({memory_quota})"
            )));
        }
        if memory_quota < 0 {
            hint_offs.remove("memory_quota");
            warns.push(tidb_base::errors::new_no_stack_error(
                "The use of MEMORY_QUOTA hint is invalid, valid usage: MEMORY_QUOTA(10 MB) or MEMORY_QUOTA(10 GB)",
            ));
        } else {
            stmt_hints.has_mem_quota_hint = true;
            stmt_hints.mem_quota_query = memory_quota;
            if memory_quota == 0 {
                warns.push(tidb_base::errors::new_no_stack_error(
                    "Setting the MEMORY_QUOTA to 0 means no memory limit",
                ));
            }
        }
    }
    // Handle USE_TOJA
    if use_toja_hint_cnt != 0 {
        let use_toja_hint = hints[hint_offs["use_toja"]];
        let val = matches!(use_toja_hint.hint_data, Some(HintData::Bool(true)));
        if use_toja_hint_cnt > 1 {
            warns.push(tidb_base::errors::new_no_stack_error(format!(
                "USE_TOJA() is defined more than once, only the last definition takes effect: USE_TOJA({val})"
            )));
        }
        stmt_hints.has_allow_in_subq_to_join_and_agg_hint = true;
        stmt_hints.allow_in_subq_to_join_and_agg = val;
    }
    // Handle USE_CASCADES
    if use_cascades_hint_cnt != 0 {
        let use_cascades_hint = hints[hint_offs["use_cascades"]];
        let val = matches!(use_cascades_hint.hint_data, Some(HintData::Bool(true)));
        if use_cascades_hint_cnt > 1 {
            warns.push(tidb_base::errors::new_no_stack_error(format!(
                "USE_CASCADES() is defined more than once, only the last definition takes effect: USE_CASCADES({val})"
            )));
        }
        stmt_hints.has_enable_cascades_planner_hint = true;
        stmt_hints.enable_cascades_planner = val;
    }
    // Handle NO_INDEX_MERGE
    if no_index_merge_hint_cnt != 0 {
        if no_index_merge_hint_cnt > 1 {
            warns.push(tidb_base::errors::new_no_stack_error(
                "NO_INDEX_MERGE() is defined more than once, only the last definition takes effect",
            ));
        }
        stmt_hints.no_index_merge_hint = true;
    }
    // Handle straight_join
    if straight_join_hint_cnt != 0 {
        if straight_join_hint_cnt > 1 {
            warns.push(tidb_base::errors::new_no_stack_error(
                "STRAIGHT_JOIN() is defined more than once, only the last definition takes effect",
            ));
        }
        stmt_hints.straight_join_order = true;
    }
    // Handle READ_CONSISTENT_REPLICA
    if read_replica_hint_cnt != 0 {
        if read_replica_hint_cnt > 1 {
            warns.push(tidb_base::errors::new_no_stack_error(
                "READ_CONSISTENT_REPLICA() is defined more than once, only the last definition takes effect",
            ));
        }
        stmt_hints.has_replica_read_hint = true;
        stmt_hints.replica_read = replica_read_follower;
    }
    // Handle MAX_EXECUTION_TIME
    if max_execution_time_cnt != 0 {
        let max_exec = hints[hint_offs["max_execution_time"]];
        let val = match max_exec.hint_data {
            Some(HintData::MaxExecutionTime(v)) => v,
            _ => 0,
        };
        if max_execution_time_cnt > 1 {
            warns.push(tidb_base::errors::new_no_stack_error(format!(
                "MAX_EXECUTION_TIME() is defined more than once, only the last definition takes effect: MAX_EXECUTION_TIME({val})"
            )));
        }
        stmt_hints.has_max_execution_time = true;
        stmt_hints.max_execution_time = val;
    }
    // Handle RESOURCE_GROUP
    if resource_group_hint_cnt != 0 {
        let rg = hints[hint_offs["resource_group"]];
        let val = match &rg.hint_data {
            Some(HintData::ResourceGroup(s)) => s.clone(),
            _ => String::new(),
        };
        if resource_group_hint_cnt > 1 {
            warns.push(tidb_base::errors::new_no_stack_error(format!(
                "RESOURCE_GROUP() is defined more than once, only the last definition takes effect: RESOURCE_GROUP({val})"
            )));
        }
        stmt_hints.has_resource_group = true;
        stmt_hints.resource_group = val;
    }
    // Handle NTH_PLAN
    if force_nth_plan_cnt != 0 {
        let val = match force_nth_plan.and_then(|h| h.hint_data.as_ref()) {
            Some(HintData::NthPlan(v)) => *v,
            _ => 0,
        };
        if force_nth_plan_cnt > 1 {
            warns.push(tidb_base::errors::new_no_stack_error(format!(
                "NTH_PLAN() is defined more than once, only the last definition takes effect: NTH_PLAN({val})"
            )));
        }
        stmt_hints.force_nth_plan = val;
        if stmt_hints.force_nth_plan < 1 {
            stmt_hints.force_nth_plan = -1;
            warns.push(tidb_base::errors::new_no_stack_error(
                "the hintdata for NTH_PLAN() is too small, hint ignored",
            ));
        }
    } else {
        stmt_hints.force_nth_plan = -1;
    }
    offs.extend(hint_offs.values().copied());
    offs.extend(set_vars_offs);
    offs.sort_unstable();
    (stmt_hints, offs, warns)
}

/// isStmtHint checks whether this hint is a statement-level hint.
// go: isStmtHint L1
#[allow(dead_code)]
pub fn is_stmt_hint(h: &TableOptimizerHint) -> bool {
    matches!(
        h.hint_name.l.as_str(),
        "max_execution_time" | "memory_quota" | "resource_group"
    )
}

/// IndexJoinHints stores hint information about index nested loop join.
#[derive(Clone, Debug, Default)]
pub struct IndexJoinHints {
    pub inlj_tables: Vec<HintedTable>,
    pub inlhj_tables: Vec<HintedTable>,
    pub inlmj_tables: Vec<HintedTable>,
}

/// PlanHints are hints that are used to control the optimizer plan choices like 'use_index', 'hash_join'.
/// TODO: move ignore_plan_cache, straight_join, no_decorrelate here.
#[derive(Clone, Debug, Default)]
pub struct PlanHints {
    /// inlj_join, inlhj_join, inlmj_join
    pub index_join: IndexJoinHints,
    /// no_inlj_join, no_inlhj_join, no_inlmj_join
    pub no_index_join: IndexJoinHints,
    /// hash_join
    pub hash_join: Vec<HintedTable>,
    /// no_hash_join
    pub no_hash_join: Vec<HintedTable>,
    /// merge_join
    pub sort_merge_join: Vec<HintedTable>,
    /// no_merge_join
    pub no_merge_join: Vec<HintedTable>,
    /// bcj_join
    pub broadcast_join: Vec<HintedTable>,
    /// shuffle_join
    pub shuffle_join: Vec<HintedTable>,
    /// use_index, ignore_index
    pub index_hint_list: Vec<HintedIndex>,
    /// use_index_merge
    pub index_merge_hint_list: Vec<HintedIndex>,
    /// isolation_read_engines(xx=tiflash)
    pub tiflash_tables: Vec<HintedTable>,
    /// isolation_read_engines(xx=tikv)
    pub tikv_tables: Vec<HintedTable>,
    /// leading
    pub leading_join_order: Vec<HintedTable>,
    /// leading recursive (nil on the production path: see [`LeadingList`])
    pub leading_list: Option<Box<LeadingList>>,
    /// hash_join_build
    pub hj_build: Vec<HintedTable>,
    /// hash_join_probe
    pub hj_probe: Vec<HintedTable>,
    /// no_index_lookup_pushdown
    pub no_index_look_up_push_down: Vec<HintedTable>,

    // Hints belows are not associated with any particular table.
    /// hash_agg, merge_agg, agg_to_cop and so on
    pub prefer_agg_type: u64,
    pub prefer_agg_to_cop: bool,
    /// limit_to_cop
    pub prefer_limit_to_cop: bool,
    /// merge
    pub cte_merge: bool,
    pub time_range_hint: HintTimeRange,
}

/// Interior-mutable match flag on [`HintedTable`] / [`HintedIndex`] so a single
/// `Arc<PlanHints>` can be shared across `PlanBuilder` and every `LogicalJoin` in the same
/// query block (matching Go's `*hint.TableHints` pointer identity for `CheckAndGenerateLeadingHint`).
#[derive(Default)]
pub struct MatchedFlag(std::sync::atomic::AtomicBool);

impl MatchedFlag {
    /// Creates a new `MatchedFlag`.
    pub const fn new(v: bool) -> Self {
        Self(std::sync::atomic::AtomicBool::new(v))
    }

    /// Reads the current matched state.
    pub fn get(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Sets the matched state.
    pub fn set(&self, v: bool) {
        self.0.store(v, std::sync::atomic::Ordering::Relaxed);
    }
}

impl Clone for MatchedFlag {
    fn clone(&self) -> Self {
        Self::new(self.get())
    }
}

impl std::fmt::Debug for MatchedFlag {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.get(), f)
    }
}

impl PartialEq for MatchedFlag {
    fn eq(&self, other: &Self) -> bool {
        self.get() == other.get()
    }
}

impl Eq for MatchedFlag {}

/// HintedTable indicates which table this hint should take effect on.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HintedTable {
    /// the database name
    pub db_name: CIStr,
    /// the table name
    pub tbl_name: CIStr,
    /// partition information
    pub partitions: Vec<CIStr>,
    /// the select block offset of this hint
    pub select_offset: isize,
    /// whether this hint is applied successfully
    pub matched: MatchedFlag,
}

impl HintedTable {
    /// Match checks whether the hint is matched with the given dbName and tblName.
    // go: HintedTable.Match L1
    pub fn matches(&self, other: &HintedTable) -> bool {
        self.select_offset == other.select_offset
            && self.tbl_name.l == other.tbl_name.l
            && (self.db_name.l == other.db_name.l
                || self.db_name.l == "*"
                || other.db_name.l == "*") // for cross-db bindings, e.g. *.t
    }
}

/// HintedIndex indicates which index this hint should take effect on.
#[derive(Clone, Debug, Default)]
pub struct HintedIndex {
    /// the database name
    pub db_name: CIStr,
    /// the table name
    pub tbl_name: CIStr,
    /// partition information
    pub partitions: Vec<CIStr>,
    /// the original parser index hint structure
    pub index_hint: Option<Box<IndexHint>>,
    /// whether to push down the index lookup
    pub push_down_look_up: bool,
    /// Matched indicates whether this index hint
    /// has been successfully applied to a DataSource.
    /// If an HintedIndex is not Matched after building
    /// a Select statement, we will generate a warning for it.
    pub matched: MatchedFlag,
}

impl HintedIndex {
    /// Match checks whether the hint is matched with the given dbName and tblName.
    // go: HintedIndex.Match L1
    pub fn matches(&self, db_name: &CIStr, tbl_name: &CIStr) -> bool {
        self.tbl_name.l == tbl_name.l && (self.db_name.l == db_name.l || self.db_name.l == "*")
    }

    /// ShouldPushDownIndexLookUp returns whether the hint indicates to push down index lookup.
    // go: HintedIndex.ShouldPushDownIndexLookUp L1
    pub fn should_push_down_index_look_up(&self) -> bool {
        self.index_hint
            .as_deref()
            .is_some_and(|h| h.hint_type == IndexHintType::Use)
            && self.push_down_look_up
    }

    /// HintTypeString returns the string representation of the hint type.
    // go: HintedIndex.HintTypeString L1
    pub fn hint_type_string(&self) -> &'static str {
        match self.index_hint.as_deref().map(|h| h.hint_type) {
            Some(IndexHintType::Use) => {
                if self.push_down_look_up {
                    HintIndexLookUpPushDown
                } else {
                    "use_index"
                }
            }
            Some(IndexHintType::Ignore) => "ignore_index",
            Some(IndexHintType::Force) => "force_index",
            _ => "",
        }
    }

    /// IndexString formats the IndexHint as DBName.tableName[, indexNames].
    // go: HintedIndex.IndexString L1
    pub fn index_string(&self) -> String {
        let index_list_string = match self.index_hint.as_deref() {
            Some(ih) if !ih.index_names.is_empty() => {
                let names: Vec<String> = ih.index_names.iter().map(|n| n.l()).collect();
                format!(", {}", names.join(", "))
            }
            _ => String::new(),
        };
        format!(
            "{}.{}{}",
            self.db_name.o, self.tbl_name.o, index_list_string
        )
    }
}

/// Go's `PlanHints.If*` methods take the tables as variadic `...*HintedTable`; a nil entry
/// is `None`.
impl PlanHints {
    /// IfPreferMergeJoin checks whether the join hint is merge join.
    // go: PlanHints.IfPreferMergeJoin L1
    pub fn if_prefer_merge_join(&self, table_names: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(table_names, &self.sort_merge_join)
    }

    /// IfPreferBroadcastJoin checks whether the join hint is broadcast join.
    // go: PlanHints.IfPreferBroadcastJoin L1
    pub fn if_prefer_broadcast_join(&self, table_names: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(table_names, &self.broadcast_join)
    }

    /// IfPreferShuffleJoin checks whether the join hint is shuffle join.
    // go: PlanHints.IfPreferShuffleJoin L1
    pub fn if_prefer_shuffle_join(&self, table_names: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(table_names, &self.shuffle_join)
    }

    /// IfPreferHashJoin checks whether the join hint is hash join.
    // go: PlanHints.IfPreferHashJoin L1
    pub fn if_prefer_hash_join(&self, table_names: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(table_names, &self.hash_join)
    }

    /// IfPreferNoHashJoin checks whether the join hint is no hash join.
    // go: PlanHints.IfPreferNoHashJoin L1
    pub fn if_prefer_no_hash_join(&self, table_names: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(table_names, &self.no_hash_join)
    }

    /// IfPreferNoMergeJoin checks whether the join hint is no merge join.
    // go: PlanHints.IfPreferNoMergeJoin L1
    pub fn if_prefer_no_merge_join(&self, table_names: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(table_names, &self.no_merge_join)
    }

    /// IfPreferHJBuild checks whether the join hint is hash join build side.
    // go: PlanHints.IfPreferHJBuild L1
    pub fn if_prefer_hj_build(&self, table_names: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(table_names, &self.hj_build)
    }

    /// IfPreferHJProbe checks whether the join hint is hash join probe side.
    // go: PlanHints.IfPreferHJProbe L1
    pub fn if_prefer_hj_probe(&self, table_names: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(table_names, &self.hj_probe)
    }

    /// IfPreferINLJ checks whether the join hint is index nested loop join.
    // go: PlanHints.IfPreferINLJ L1
    pub fn if_prefer_inlj(&self, table_names: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(table_names, &self.index_join.inlj_tables)
    }

    /// IfPreferINLHJ checks whether the join hint is index nested loop hash join.
    // go: PlanHints.IfPreferINLHJ L1
    pub fn if_prefer_inlhj(&self, table_names: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(table_names, &self.index_join.inlhj_tables)
    }

    /// IfPreferINLMJ checks whether the join hint is index nested loop merge join.
    // go: PlanHints.IfPreferINLMJ L1
    pub fn if_prefer_inlmj(&self, table_names: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(table_names, &self.index_join.inlmj_tables)
    }

    /// IfPreferNoIndexJoin checks whether the join hint is no index join.
    // go: PlanHints.IfPreferNoIndexJoin L1
    pub fn if_prefer_no_index_join(&self, table_names: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(table_names, &self.no_index_join.inlj_tables)
    }

    /// IfPreferNoIndexHashJoin checks whether the join hint is no index hash join.
    // go: PlanHints.IfPreferNoIndexHashJoin L1
    pub fn if_prefer_no_index_hash_join(&self, table_names: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(table_names, &self.no_index_join.inlhj_tables)
    }

    /// IfPreferNoIndexMergeJoin checks whether the join hint is no index merge join.
    // go: PlanHints.IfPreferNoIndexMergeJoin L1
    pub fn if_prefer_no_index_merge_join(&self, table_names: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(table_names, &self.no_index_join.inlmj_tables)
    }

    /// IfNoIndexLookUpPushDown checks whether to disable push down index lookup for the table.
    // go: PlanHints.IfNoIndexLookUpPushDown L1
    pub fn if_no_index_look_up_push_down(&self, table_names: &[Option<&HintedTable>]) -> bool {
        Self::match_table_name(table_names, &self.no_index_look_up_push_down)
    }

    /// IfPreferTiFlash checks whether the hint hit the need of TiFlash.
    // go: PlanHints.IfPreferTiFlash L1
    pub fn if_prefer_tiflash(&self, table_name: Option<&HintedTable>) -> Option<HintedTable> {
        Self::match_tikv_or_tiflash(table_name, &self.tiflash_tables)
    }

    /// IfPreferTiKV checks whether the hint hit the need of TiKV.
    // go: PlanHints.IfPreferTiKV L1
    pub fn if_prefer_tikv(&self, table_name: Option<&HintedTable>) -> Option<HintedTable> {
        Self::match_tikv_or_tiflash(table_name, &self.tikv_tables)
    }

    /// Go returns `&tbl`, the loop variable: a copy of the entry taken before its `Matched`
    /// is set.
    // go: PlanHints.matchTiKVOrTiFlash L1
    fn match_tikv_or_tiflash(
        table_name: Option<&HintedTable>,
        hint_tables: &[HintedTable],
    ) -> Option<HintedTable> {
        let table_name = table_name?;
        for tbl in hint_tables {
            if tbl.matches(table_name) {
                let copy = tbl.clone();
                tbl.matched.set(true);
                return Some(copy);
            }
        }
        None
    }

    /// MatchTableName checks whether the hint hit the need.
    /// Only need either side matches one on the list.
    /// Even though you can put 2 tables on the list,
    /// it doesn't mean optimizer will reorder to make them
    /// join directly.
    /// Which it joins on with depend on sequence of traverse
    /// and without reorder, user might adjust themselves.
    /// This is similar to MySQL hints.
    // go: PlanHints.MatchTableName L1
    pub fn match_table_name(tables: &[Option<&HintedTable>], hint_tables: &[HintedTable]) -> bool {
        let mut hint_matched = false;
        for table in tables {
            for cur_entry in hint_tables {
                let Some(table) = table else {
                    continue;
                };
                if cur_entry.matches(table) {
                    cur_entry.matched.set(true);
                    hint_matched = true;
                    break;
                }
            }
        }
        hint_matched
    }
}

/// ParsePlanHints parses *ast.TableOptimizerHint to PlanHints.
///
/// Returns the plan hints and the sub-query hint flags (`HintFlagSemiJoinRewrite` /
/// `HintFlagNoDecorrelate`). The warning handler is Go's `hintWarnHandler` argument.
// go: ParsePlanHints L1
#[allow(clippy::too_many_arguments, non_upper_case_globals)]
pub fn parse_plan_hints(
    hints: &[TableOptimizerHint],
    current_level: isize,
    current_db: &str,
    hint_processor: Option<&QBHintHandler>,
    straight_join_order: bool,
    handling_in_subquery: bool,
    handling_exists_subquery: bool,
    not_handling_subquery: bool,
    warn_handler: &dyn HintWarnHandler,
) -> (PlanHints, u64) {
    let mut sort_merge_tables = Vec::new();
    let mut inlj_tables = Vec::new();
    let mut inlhj_tables = Vec::new();
    let mut inlmj_tables = Vec::new();
    let mut hash_join_tables = Vec::new();
    let mut bc_tables = Vec::new();
    let mut no_index_join_tables = Vec::new();
    let mut no_index_hash_join_tables = Vec::new();
    let mut no_index_merge_join_tables = Vec::new();
    let mut no_hash_join_tables = Vec::new();
    let mut no_merge_join_tables = Vec::new();
    let mut no_index_look_up_push_down_tables = Vec::new();
    let mut shuffle_join_tables = Vec::new();
    let mut index_hint_list = Vec::new();
    let mut index_merge_hint_list = Vec::new();
    let mut tiflash_tables = Vec::new();
    let mut tikv_tables = Vec::new();
    let mut prefer_agg_type: u64 = 0;
    let mut prefer_agg_to_cop = false;
    let mut time_range_hint = HintTimeRange::default();
    let mut prefer_limit_to_cop = false;
    let mut cte_merge = false;
    let mut leading_join_order = Vec::new();
    let mut hj_build_tables = Vec::new();
    let mut hj_probe_tables = Vec::new();
    let mut leading_hint_cnt = 0usize;
    let mut leading_list: Option<Box<LeadingList>> = None;
    let mut sub_query_hint_flags: u64 = 0;

    for hint in hints {
        let name_l = hint.hint_name.l.as_str();
        // Set warning for the hint that requires the table name.
        if matches!(
            name_l,
            TiDBMergeJoin
                | HintSMJ
                | TiDBIndexNestedLoopJoin
                | HintINLJ
                | HintINLHJ
                | HintINLMJ
                | HintNoHashJoin
                | HintNoMergeJoin
                | TiDBHashJoin
                | HintHJ
                | HintUseIndex
                | HintIgnoreIndex
                | HintForceIndex
                | HintOrderIndex
                | HintNoOrderIndex
                | HintIndexLookUpPushDown
                | HintIndexMerge
                | HintLeading
        ) && hint.tables.is_empty()
        {
            let mut sb = String::new();
            hint.restore_zero_flags(&mut sb);
            warn_handler.set_hint_warning(&format!(
                "Hint {sb} is inapplicable. Please specify the table names in the arguments."
            ));
            continue;
        }

        match name_l {
            TiDBMergeJoin | HintSMJ => {
                sort_merge_tables.extend(table_names2_hint_table_info(
                    current_db,
                    name_l,
                    &hint.tables,
                    hint_processor,
                    current_level,
                    warn_handler,
                ));
            }
            TiDBBroadCastJoin | HintBCJ => {
                bc_tables.extend(table_names2_hint_table_info(
                    current_db,
                    name_l,
                    &hint.tables,
                    hint_processor,
                    current_level,
                    warn_handler,
                ));
            }
            HintShuffleJoin => {
                shuffle_join_tables.extend(table_names2_hint_table_info(
                    current_db,
                    name_l,
                    &hint.tables,
                    hint_processor,
                    current_level,
                    warn_handler,
                ));
            }
            TiDBIndexNestedLoopJoin | HintINLJ => {
                inlj_tables.extend(table_names2_hint_table_info(
                    current_db,
                    name_l,
                    &hint.tables,
                    hint_processor,
                    current_level,
                    warn_handler,
                ));
            }
            HintINLHJ => {
                inlhj_tables.extend(table_names2_hint_table_info(
                    current_db,
                    name_l,
                    &hint.tables,
                    hint_processor,
                    current_level,
                    warn_handler,
                ));
            }
            HintINLMJ => {
                if !hint.tables.is_empty() {
                    warn_handler.set_hint_warning(
                        "The INDEX MERGE JOIN hint is deprecated for usage, try other hints.",
                    );
                    continue;
                }
            }
            TiDBHashJoin | HintHJ => {
                hash_join_tables.extend(table_names2_hint_table_info(
                    current_db,
                    name_l,
                    &hint.tables,
                    hint_processor,
                    current_level,
                    warn_handler,
                ));
            }
            HintNoHashJoin => {
                no_hash_join_tables.extend(table_names2_hint_table_info(
                    current_db,
                    name_l,
                    &hint.tables,
                    hint_processor,
                    current_level,
                    warn_handler,
                ));
            }
            HintNoMergeJoin => {
                no_merge_join_tables.extend(table_names2_hint_table_info(
                    current_db,
                    name_l,
                    &hint.tables,
                    hint_processor,
                    current_level,
                    warn_handler,
                ));
            }
            HintNoIndexJoin => {
                no_index_join_tables.extend(table_names2_hint_table_info(
                    current_db,
                    name_l,
                    &hint.tables,
                    hint_processor,
                    current_level,
                    warn_handler,
                ));
            }
            HintNoIndexHashJoin => {
                no_index_hash_join_tables.extend(table_names2_hint_table_info(
                    current_db,
                    name_l,
                    &hint.tables,
                    hint_processor,
                    current_level,
                    warn_handler,
                ));
            }
            HintNoIndexMergeJoin => {
                no_index_merge_join_tables.extend(table_names2_hint_table_info(
                    current_db,
                    name_l,
                    &hint.tables,
                    hint_processor,
                    current_level,
                    warn_handler,
                ));
            }
            HintMPP1PhaseAgg => prefer_agg_type |= PreferMPP1PhaseAgg,
            HintMPP2PhaseAgg => prefer_agg_type |= PreferMPP2PhaseAgg,
            HintHashJoinBuild => {
                hj_build_tables.extend(table_names2_hint_table_info(
                    current_db,
                    name_l,
                    &hint.tables,
                    hint_processor,
                    current_level,
                    warn_handler,
                ));
            }
            HintHashJoinProbe => {
                hj_probe_tables.extend(table_names2_hint_table_info(
                    current_db,
                    name_l,
                    &hint.tables,
                    hint_processor,
                    current_level,
                    warn_handler,
                ));
            }
            HintHashAgg => prefer_agg_type |= PreferHashAgg,
            HintStreamAgg => prefer_agg_type |= PreferStreamAgg,
            HintAggToCop => prefer_agg_to_cop = true,
            HintNoIndexLookUpPushDown => {
                if !hint.indexes.is_empty() {
                    warn_handler.set_hint_warning(
                        "hint NO_INDEX_LOOKUP_PUSH_DOWN is inapplicable, only table name without indexes is supported",
                    );
                    continue;
                }
                if let Some(tbl0) = hint.tables.first() {
                    let db_name = if tbl0.db_name.l.is_empty() {
                        CIStr::new(current_db)
                    } else {
                        tbl0.db_name.clone()
                    };
                    no_index_look_up_push_down_tables.push(HintedTable {
                        db_name,
                        tbl_name: tbl0.table_name.clone(),
                        ..Default::default()
                    });
                }
            }
            HintUseIndex
            | HintIgnoreIndex
            | HintForceIndex
            | HintOrderIndex
            | HintNoOrderIndex
            | HintIndexLookUpPushDown => {
                let tbl0 = &hint.tables[0];
                let db_name = if tbl0.db_name.l.is_empty() {
                    CIStr::new(current_db)
                } else {
                    tbl0.db_name.clone()
                };
                let mut push_down_look_up = false;
                let hint_type = match name_l {
                    HintUseIndex => IndexHintType::Use,
                    HintIgnoreIndex => IndexHintType::Ignore,
                    HintForceIndex => IndexHintType::Force,
                    HintOrderIndex => IndexHintType::OrderIndex,
                    HintNoOrderIndex => IndexHintType::NoOrderIndex,
                    HintIndexLookUpPushDown => {
                        if hint.indexes.is_empty() {
                            warn_handler.set_hint_warning(
                                "hint INDEX_LOOKUP_PUSH_DOWN is inapplicable, the index names should be specified",
                            );
                            continue;
                        }
                        push_down_look_up = true;
                        IndexHintType::Use
                    }
                    _ => unreachable!(),
                };
                index_hint_list.push(HintedIndex {
                    db_name,
                    tbl_name: tbl0.table_name.clone(),
                    partitions: tbl0.partition_list.clone(),
                    index_hint: Some(Box::new(IndexHint {
                        index_names: hint
                            .indexes
                            .iter()
                            .map(|c| tidb_parser::ast::CIStr::new(c.o.clone()))
                            .collect(),
                        hint_type,
                        hint_scope: IndexHintScope::ForScan,
                        unported: None,
                    })),
                    push_down_look_up,
                    matched: MatchedFlag::new(false),
                });
            }
            HintReadFromStorage => {
                if let Some(HintData::ReadFromStorage(storage)) = &hint.hint_data {
                    match storage.l.as_str() {
                        HintTiFlash => {
                            tiflash_tables.extend(table_names2_hint_table_info(
                                current_db,
                                name_l,
                                &hint.tables,
                                hint_processor,
                                current_level,
                                warn_handler,
                            ));
                        }
                        HintTiKV => {
                            tikv_tables.extend(table_names2_hint_table_info(
                                current_db,
                                name_l,
                                &hint.tables,
                                hint_processor,
                                current_level,
                                warn_handler,
                            ));
                        }
                        _ => {}
                    }
                }
            }
            HintIndexMerge => {
                let tbl0 = &hint.tables[0];
                let db_name = if tbl0.db_name.l.is_empty() {
                    CIStr::new(current_db)
                } else {
                    tbl0.db_name.clone()
                };
                index_merge_hint_list.push(HintedIndex {
                    db_name,
                    tbl_name: tbl0.table_name.clone(),
                    partitions: tbl0.partition_list.clone(),
                    index_hint: Some(Box::new(IndexHint {
                        index_names: hint
                            .indexes
                            .iter()
                            .map(|c| tidb_parser::ast::CIStr::new(c.o.clone()))
                            .collect(),
                        hint_type: IndexHintType::Use,
                        hint_scope: IndexHintScope::ForScan,
                        unported: None,
                    })),
                    push_down_look_up: false,
                    matched: MatchedFlag::new(false),
                });
            }
            HintTimeRange => {
                if let Some(HintData::TimeRange(tr)) = &hint.hint_data {
                    time_range_hint = tr.clone();
                }
            }
            HintLimitToCop => prefer_limit_to_cop = true,
            HintMerge => {
                if !hint.tables.is_empty() {
                    warn_handler.set_hint_warning(
                        "The MERGE hint is not used correctly, maybe it inputs a table name.",
                    );
                    continue;
                }
                cte_merge = true;
            }
            HintLeading => {
                if leading_hint_cnt == 0 {
                    leading_join_order.extend(table_names2_hint_table_info(
                        current_db,
                        name_l,
                        &hint.tables,
                        hint_processor,
                        current_level,
                        warn_handler,
                    ));
                    if let Some(HintData::Leading(list)) = &hint.hint_data {
                        leading_list = Some(Box::new(list.clone()));
                    }
                }
                leading_hint_cnt += 1;
            }
            HintSemiJoinRewrite => {
                if !handling_exists_subquery && !handling_in_subquery {
                    warn_handler.set_hint_warning(
                        "The SEMI_JOIN_REWRITE hint is not used correctly, maybe it's not in a subquery or the subquery is not IN/EXISTS clause.",
                    );
                    continue;
                }
                sub_query_hint_flags |= HintFlagSemiJoinRewrite;
            }
            HintNoDecorrelate => {
                if not_handling_subquery {
                    warn_handler.set_hint_warning(
                        "NO_DECORRELATE() is inapplicable because it's not in an IN subquery, an EXISTS subquery, an ANY/ALL/SOME subquery or a scalar subquery.",
                    );
                    continue;
                }
                sub_query_hint_flags |= HintFlagNoDecorrelate;
            }
            _ => {}
        }
    }

    if leading_hint_cnt > 1 || (leading_hint_cnt > 0 && straight_join_order) {
        // If there are more leading hints or the straight_join hint exists, all leading hints will be invalid.
        leading_join_order.clear();
        if leading_hint_cnt > 1 {
            warn_handler.set_hint_warning(
                "We can only use one leading hint at most, when multiple leading hints are used, all leading hints will be invalid",
            );
        } else if straight_join_order {
            warn_handler.set_hint_warning(
                "We can only use the straight_join hint, when we use the leading hint and straight_join hint at the same time, all leading hints will be invalid",
            );
        }
    }

    // `inlmj_tables` stays empty because HintINLMJ emits a deprecation warning and skips.
    let _ = &mut inlmj_tables;

    (
        PlanHints {
            sort_merge_join: sort_merge_tables,
            broadcast_join: bc_tables,
            shuffle_join: shuffle_join_tables,
            index_join: IndexJoinHints {
                inlj_tables,
                inlhj_tables,
                inlmj_tables,
            },
            no_index_join: IndexJoinHints {
                inlj_tables: no_index_join_tables,
                inlhj_tables: no_index_hash_join_tables,
                inlmj_tables: no_index_merge_join_tables,
            },
            hash_join: hash_join_tables,
            no_hash_join: no_hash_join_tables,
            no_merge_join: no_merge_join_tables,
            index_hint_list,
            tiflash_tables,
            tikv_tables,
            prefer_agg_to_cop,
            prefer_agg_type,
            index_merge_hint_list,
            time_range_hint,
            prefer_limit_to_cop,
            cte_merge,
            leading_join_order,
            leading_list,
            hj_build: hj_build_tables,
            hj_probe: hj_probe_tables,
            no_index_look_up_push_down: no_index_look_up_push_down_tables,
        },
        sub_query_hint_flags,
    )
}

/// RemoveDuplicatedHints removes duplicated hints in this hint list.
// go: RemoveDuplicatedHints L1
#[allow(dead_code)]
pub fn remove_duplicated_hints(hints: Vec<TableOptimizerHint>) -> Vec<TableOptimizerHint> {
    if hints.len() < 2 {
        return hints;
    }
    let mut seen = HashSet::with_capacity(hints.len());
    let mut res = Vec::with_capacity(hints.len());
    for hint in hints {
        let key = restore_table_optimizer_hint(&hint);
        if seen.insert(key) {
            res.push(hint);
        }
    }
    res
}

/// tableNames2HintTableInfo converts table names to HintedTable.
// go: tableNames2HintTableInfo L1
#[allow(non_upper_case_globals)]
fn table_names2_hint_table_info(
    current_db: &str,
    hint_name: &str,
    hint_tables: &[HintTable],
    p: Option<&QBHintHandler>,
    current_offset: isize,
    warn_handler: &dyn HintWarnHandler,
) -> Vec<HintedTable> {
    if hint_tables.is_empty() {
        return Vec::new();
    }
    let mut hint_table_infos = Vec::with_capacity(hint_tables.len());
    let default_db_name = CIStr::new(current_db);
    let mut is_inapplicable = false;
    for hint_table in hint_tables {
        let select_offset = match p {
            Some(hp) => hp.get_hint_offset(&hint_table.qb_name, current_offset),
            None => current_offset,
        };
        let mut table_info = HintedTable {
            db_name: hint_table.db_name.clone(),
            tbl_name: hint_table.table_name.clone(),
            partitions: hint_table.partition_list.clone(),
            select_offset,
            matched: MatchedFlag::new(false),
        };
        if table_info.db_name.l.is_empty() {
            table_info.db_name = default_db_name.clone();
        }
        if matches!(
            hint_name,
            TiDBMergeJoin
                | HintSMJ
                | TiDBIndexNestedLoopJoin
                | HintINLJ
                | HintINLHJ
                | HintINLMJ
                | TiDBHashJoin
                | HintHJ
                | HintLeading
        ) && !table_info.partitions.is_empty()
        {
            is_inapplicable = true;
        }
        hint_table_infos.push(table_info);
    }
    if is_inapplicable {
        warn_handler.set_hint_warning_from_error(errors::new(format!(
            "Optimizer Hint {} is inapplicable on specified partitions",
            restore2_join_hint(hint_name, &hint_table_infos)
        )));
        return Vec::new();
    }
    hint_table_infos
}

// go: restore2TableHint L1
fn restore2_table_hint(hint_tables: &[HintedTable]) -> String {
    let mut buf = String::new();
    for (i, table) in hint_tables.iter().enumerate() {
        buf.push_str(&table.tbl_name.l);
        if !table.partitions.is_empty() {
            buf.push_str(" PARTITION(");
            for (j, partition) in table.partitions.iter().enumerate() {
                if j > 0 {
                    buf.push_str(", ");
                }
                buf.push_str(&partition.l);
            }
            buf.push(')');
        }
        if i + 1 < hint_tables.len() {
            buf.push_str(", ");
        }
    }
    buf
}

/// Restore2JoinHint restores join hint to string.
// go: Restore2JoinHint L1
pub fn restore2_join_hint(hint_type: &str, hint_tables: &[HintedTable]) -> String {
    if hint_tables.is_empty() {
        return hint_type.to_uppercase();
    }
    format!(
        "/*+ {}({}) */",
        hint_type.to_uppercase(),
        restore2_table_hint(hint_tables)
    )
}

/// Restore2IndexHint restores index hint to string.
// go: Restore2IndexHint L1
#[allow(dead_code)]
pub fn restore2_index_hint(hint_type: &str, hint_index: &HintedIndex) -> String {
    let mut buf = String::from("/*+ ");
    buf.push_str(&hint_type.to_uppercase());
    buf.push('(');
    buf.push_str(&restore2_table_hint(&[HintedTable {
        db_name: hint_index.db_name.clone(),
        tbl_name: hint_index.tbl_name.clone(),
        partitions: hint_index.partitions.clone(),
        ..Default::default()
    }]));
    if let Some(ih) = hint_index.index_hint.as_deref()
        && !ih.index_names.is_empty()
    {
        for (i, index_name) in ih.index_names.iter().enumerate() {
            if i > 0 {
                buf.push(',');
            }
            buf.push(' ');
            buf.push_str(&index_name.l());
        }
    }
    buf.push_str(") */");
    buf
}

/// Restore2StorageHint restores storage hint to string.
// go: Restore2StorageHint L1
pub fn restore2_storage_hint(
    tiflash_tables: &[HintedTable],
    tikv_tables: &[HintedTable],
) -> String {
    let mut buf = String::from("/*+ ");
    buf.push_str(&HintReadFromStorage.to_uppercase());
    buf.push('(');
    if !tiflash_tables.is_empty() {
        buf.push_str("tiflash[");
        buf.push_str(&restore2_table_hint(tiflash_tables));
        buf.push(']');
        if !tikv_tables.is_empty() {
            buf.push_str(", ");
        }
    }
    if !tikv_tables.is_empty() {
        buf.push_str("tikv[");
        buf.push_str(&restore2_table_hint(tikv_tables));
        buf.push(']');
    }
    buf.push_str(") */");
    buf
}

/// ExtractUnmatchedTables extracts unmatched tables from hintTables.
// go: ExtractUnmatchedTables L1
pub fn extract_unmatched_tables(hint_tables: &[HintedTable]) -> Vec<String> {
    hint_tables
        .iter()
        .filter(|t| !t.matched.get())
        .map(|t| t.tbl_name.o.clone())
        .collect()
}

/// CollectUnmatchedHintWarnings collects warnings for unmatched hints from this PlanHints.
// go: CollectUnmatchedHintWarnings L1
pub fn collect_unmatched_hint_warnings(hint_info: &PlanHints) -> Vec<String> {
    let mut warnings = Vec::new();
    warnings.extend(collect_unmatched_index_hint_warning(
        &hint_info.index_hint_list,
        false,
    ));
    warnings.extend(collect_unmatched_index_hint_warning(
        &hint_info.index_merge_hint_list,
        true,
    ));
    warnings.extend(collect_unmatched_join_hint_warning(
        HintINLJ,
        TiDBIndexNestedLoopJoin,
        &hint_info.index_join.inlj_tables,
    ));
    warnings.extend(collect_unmatched_join_hint_warning(
        HintINLHJ,
        "",
        &hint_info.index_join.inlhj_tables,
    ));
    warnings.extend(collect_unmatched_join_hint_warning(
        HintINLMJ,
        "",
        &hint_info.index_join.inlmj_tables,
    ));
    warnings.extend(collect_unmatched_join_hint_warning(
        HintSMJ,
        TiDBMergeJoin,
        &hint_info.sort_merge_join,
    ));
    warnings.extend(collect_unmatched_join_hint_warning(
        HintBCJ,
        TiDBBroadCastJoin,
        &hint_info.broadcast_join,
    ));
    warnings.extend(collect_unmatched_join_hint_warning(
        HintShuffleJoin,
        HintShuffleJoin,
        &hint_info.shuffle_join,
    ));
    warnings.extend(collect_unmatched_join_hint_warning(
        HintHJ,
        TiDBHashJoin,
        &hint_info.hash_join,
    ));
    warnings.extend(collect_unmatched_join_hint_warning(
        HintHashJoinBuild,
        "",
        &hint_info.hj_build,
    ));
    warnings.extend(collect_unmatched_join_hint_warning(
        HintHashJoinProbe,
        "",
        &hint_info.hj_probe,
    ));
    warnings.extend(collect_unmatched_join_hint_warning(
        HintLeading,
        "",
        &hint_info.leading_join_order,
    ));
    warnings.extend(collect_unmatched_storage_hint_warning(
        &hint_info.tiflash_tables,
        &hint_info.tikv_tables,
    ));
    warnings
}

// go: collectUnmatchedIndexHintWarning L1
fn collect_unmatched_index_hint_warning(
    index_hints: &[HintedIndex],
    used_for_index_merge: bool,
) -> Vec<String> {
    let mut warnings = Vec::new();
    for hint in index_hints {
        if !hint.matched.get() {
            let hint_type_string = if used_for_index_merge {
                "use_index_merge"
            } else {
                hint.hint_type_string()
            };
            warnings.push(format!(
                "{}({}) is inapplicable, check whether the table({}.{}) exists",
                hint_type_string,
                hint.index_string(),
                hint.db_name.o,
                hint.tbl_name.o,
            ));
        }
    }
    warnings
}

// go: collectUnmatchedJoinHintWarning L1
fn collect_unmatched_join_hint_warning(
    join_type: &str,
    join_type_alias: &str,
    hint_tables: &[HintedTable],
) -> Vec<String> {
    let unmatched = extract_unmatched_tables(hint_tables);
    if unmatched.is_empty() {
        return Vec::new();
    }
    let alias_part = if !join_type_alias.is_empty() {
        format!(" or {}", restore2_join_hint(join_type_alias, hint_tables))
    } else {
        String::new()
    };
    vec![format!(
        "There are no matching table names for ({}) in optimizer hint {}{}. Maybe you can use the table alias name",
        unmatched.join(", "),
        restore2_join_hint(join_type, hint_tables),
        alias_part,
    )]
}

// go: collectUnmatchedStorageHintWarning L1
fn collect_unmatched_storage_hint_warning(
    tiflash_tables: &[HintedTable],
    tikv_tables: &[HintedTable],
) -> Vec<String> {
    let mut unmatched = extract_unmatched_tables(tiflash_tables);
    unmatched.extend(extract_unmatched_tables(tikv_tables));
    if unmatched.is_empty() {
        return Vec::new();
    }
    vec![format!(
        "There are no matching table names for ({}) in optimizer hint {}. Maybe you can use the table alias name",
        unmatched.join(", "),
        restore2_storage_hint(tiflash_tables, tikv_tables),
    )]
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use tidb_parser::{Pos, parse_hint};

    fn t(db: &str, tbl: &str, off: isize) -> HintedTable {
        HintedTable {
            db_name: CIStr::new(db),
            tbl_name: CIStr::new(tbl),
            select_offset: off,
            ..Default::default()
        }
    }

    struct CollectWarn(RefCell<Vec<String>>);
    impl CollectWarn {
        fn new() -> Self {
            Self(RefCell::new(Vec::new()))
        }
        fn take(&self) -> Vec<String> {
            self.0.borrow().clone()
        }
    }
    impl HintWarnHandler for CollectWarn {
        fn set_hint_warning(&self, warn: &str) {
            self.0.borrow_mut().push(warn.to_owned());
        }
        fn set_hint_warning_from_error(&self, err: Error) {
            self.0.borrow_mut().push(err.to_string());
        }
    }

    fn hints_from(raw: &str) -> Vec<TableOptimizerHint> {
        let (hs, ws) = parse_hint(
            raw,
            tidb_base::mysql::SQLMode(0),
            Pos {
                line: 1,
                col: 0,
                offset: 0,
            },
        );
        assert!(ws.is_empty(), "{raw}: {ws:?}");
        hs
    }

    #[test]
    fn empty_hint_lists_give_go_zero_values() {
        let (sh, offs, warns) =
            parse_stmt_hints(&[], &|_, _| (true, None), &|_, _, _| Ok(0), "test", 1);
        // Go returns the zero StmtHints: ForceNthPlan stays 0 (not -1).
        assert_eq!(sh.force_nth_plan, 0);
        assert!(!sh.has_resource_group && sh.set_vars.is_empty());
        assert!(offs.is_empty() && warns.is_empty());

        let w = CollectWarn::new();
        let (ph, flags) = parse_plan_hints(&[], 1, "test", None, true, false, false, true, &w);
        assert_eq!(flags, 0);
        assert!(w.take().is_empty());
        assert!(ph.hash_join.is_empty() && ph.index_hint_list.is_empty());
        assert!(ph.leading_list.is_none() && !ph.cte_merge && !ph.prefer_limit_to_cop);
    }

    #[test]
    fn parse_stmt_and_plan_hints_match_go() {
        let hs = hints_from(
            "/*+ MAX_EXECUTION_TIME(1000) MEMORY_QUOTA(10 MB) NTH_PLAN(2) WRITE_SLOW_LOG SET_VAR(a=1) SET_VAR(a=2) */",
        );
        let refs: Vec<&TableOptimizerHint> = hs.iter().collect();
        let (sh, offs, warns) =
            parse_stmt_hints(&refs, &|_, _| (true, None), &|_, _, _| Ok(0), "test", 1);
        assert_eq!(sh.max_execution_time, 1000);
        assert_eq!(sh.mem_quota_query, 10 * 1024 * 1024);
        assert_eq!(sh.force_nth_plan, 2);
        assert!(sh.write_slow_log);
        assert_eq!(sh.set_vars.get("a").map(String::as_str), Some("1"));
        assert_eq!(offs, vec![0, 1, 4]);
        assert_eq!(warns.len(), 1);

        let hs2 = hints_from(
            "/*+ HASH_JOIN(t1, t2) USE_INDEX(t1, idx_a) HASH_AGG() AGG_TO_COP() LIMIT_TO_COP() READ_FROM_STORAGE(TIKV[t1]) */",
        );
        let w = CollectWarn::new();
        let (ph, flags) = parse_plan_hints(&hs2, 1, "test", None, false, false, false, true, &w);
        assert_eq!(flags, 0);
        assert!(w.take().is_empty());
        assert_eq!(ph.hash_join.len(), 2);
        assert_eq!(ph.index_hint_list.len(), 1);
        assert_eq!(ph.prefer_agg_type, PreferHashAgg);
        assert!(ph.prefer_agg_to_cop);
        assert!(ph.prefer_limit_to_cop);
        assert_eq!(ph.tikv_tables.len(), 1);
        let unmatched = collect_unmatched_hint_warnings(&ph);
        assert_eq!(unmatched.len(), 3);
    }

    #[test]
    fn match_table_name_marks_the_first_match() {
        let ph = PlanHints {
            hash_join: vec![t("test", "t1", 1), t("*", "t2", 1), t("test", "t2", 1)],
            ..Default::default()
        };
        assert!(ph.if_prefer_hash_join(&[None, Some(&t("x", "t2", 1))]));
        assert!(
            !ph.hash_join[0].matched.get()
                && ph.hash_join[1].matched.get()
                && !ph.hash_join[2].matched.get()
        );
        assert!(!ph.if_prefer_hash_join(&[Some(&t("test", "t1", 2))]));
        assert!(!ph.if_prefer_merge_join(&[Some(&t("test", "t1", 1))]));
    }

    #[test]
    fn tikv_or_tiflash_returns_the_entry_before_matching() {
        let ph = PlanHints {
            tiflash_tables: vec![t("test", "t1", 1)],
            ..Default::default()
        };
        let got = ph.if_prefer_tiflash(Some(&t("test", "t1", 1))).unwrap();
        assert!(!got.matched.get());
        assert!(ph.tiflash_tables[0].matched.get());
        assert!(ph.if_prefer_tiflash(None).is_none());
        assert!(ph.if_prefer_tikv(Some(&t("test", "t1", 1))).is_none());
    }
}
