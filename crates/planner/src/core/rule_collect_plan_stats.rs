//! go-file: pkg/planner/core/rule_collect_plan_stats.go
//!
//! Statistics collection, index pruning, and synchronous/asynchronous stats loading rules
//! (`CollectPredicateColumnsPoint`, `SyncWaitStatsLoadPoint`, block D09.13).
// go-exception: EXC.B1 CollectPredicateColumnsPoint.expandStatsNeededColumnsForStaticPruning (static partition pruning not ported)

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tidb_base::Error;
use tidb_model::{StatePublic, StatsLoadItem, TableInfo, TableItemID};
use tidb_sessionctx::variable::tidb_vars::StatsLoadPseudoTimeout;
use tidb_statistics::asyncload::AsyncLoadHistogramNeededItems;

use crate::arena::PlanId;
use crate::base::{LogicalKind, LogicalOptRule};
use crate::logicalop::DataSource;
use crate::planctx::PlanCtx;
use crate::util::optimizetrace::LogicalOptimizeOp;

const SKIP_PLAN_CACHE_REASON_SYNC_LOAD_FALLBACK: &str =
    "sync-load timed out and fell back to pseudo stats";

/// CollectPredicateColumnsPoint collects the columns that are used in the predicates.
#[derive(Clone, Copy, Debug)]
pub struct CollectPredicateColumnsPoint;

impl LogicalOptRule for CollectPredicateColumnsPoint {
    /// Optimize implements LogicalOptRule.<0th> interface.
    // go: CollectPredicateColumnsPoint.Optimize L2 (omits write-path UpdateColStatsUsage and EXC.B1 expandStatsNeededColumnsForStaticPruning)
    fn optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        plan: PlanId,
        _opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        let plan_changed = false;
        debug_assert!(
            !ctx.vars.in_restricted_sql
                || (ctx.vars.internal_sql_scan_user_table && ctx.vars.in_restricted_sql),
            "CollectPredicateColumnsPoint should not be called in restricted SQL mode"
        );
        let sync_wait = ctx.vars.state.stats_load_sync_wait;
        let sync_load_enabled = sync_wait > 0;
        let (raw_predicate_columns, visited_phys_tbl_ids, _tid2pids) =
            crate::core::collect_column_stats_usage::collect_column_stats_usage(ctx, plan)?;
        let mut predicate_columns: HashMap<TableItemID, bool> = raw_predicate_columns
            .into_iter()
            .map(|((table_id, id, is_index), full_load)| {
                (
                    TableItemID {
                        table_id,
                        id,
                        is_index,
                        is_sync_load_failed: false,
                    },
                    full_load,
                )
            })
            .collect();
        // Read-only node omits write-path plan.SCtx().UpdateColStatsUsage(...) (delegated to Go TiDB).

        // Prepare table metadata to avoid repeatedly fetching from InfoSchema below.
        // Go: pkg/planner/core/rule_collect_plan_stats.go:60 (`plan.SCtx().GetDomainInfoSchema()`)
        if let Some(accessor) = &ctx.domain_accessor {
            accessor.note_domain_info_schema_access();
        }
        let mut tbl_id2_tbl_info: HashMap<i64, Arc<TableInfo>> = HashMap::new();
        if let Some(is) = &ctx.domain_info_schema {
            for &physical_tbl_id in &visited_phys_tbl_ids {
                if let Some(tbl_info) = is.table_by_id(physical_tbl_id)? {
                    tbl_id2_tbl_info.insert(physical_tbl_id, tbl_info);
                }
            }
        }

        self.mark_at_least_one_full_stats_load_for_each_table(
            ctx,
            &visited_phys_tbl_ids,
            &tbl_id2_tbl_info,
            &mut predicate_columns,
            sync_load_enabled,
        );
        let hist_needed_columns: Vec<StatsLoadItem> = predicate_columns
            .into_iter()
            .map(|(table_item_id, full_load)| StatsLoadItem {
                table_item_id,
                full_load,
            })
            .collect();

        // Prune indexes before collecting sync indices to avoid loading stats for indexes that will be pruned.
        // This must happen after InterestingColumns is set (which happens in CollectColumnStatsUsage).
        let kept_index_ids = prune_indexes_for_all_data_sources(ctx, plan);

        // Collect needed virtual columns from already needed columns (only for expression index stats).
        let depending_virtual_cols =
            collect_depending_virtual_cols(&tbl_id2_tbl_info, &hist_needed_columns);

        let mut cols_for_indices =
            Vec::with_capacity(hist_needed_columns.len() + depending_virtual_cols.len());
        cols_for_indices.extend_from_slice(&hist_needed_columns);
        cols_for_indices.extend_from_slice(&depending_virtual_cols);
        let hist_needed_indices =
            collect_sync_indices(ctx, &cols_for_indices, &tbl_id2_tbl_info, &kept_index_ids);
        let mut hist_needed_items =
            collect_hist_needed_items(&hist_needed_columns, &hist_needed_indices);
        // On a retry pass after `handle_stats_load_async_wait_retry` already awaited an item
        // (whether it loaded, errored, or hit the `DoChan` group deadline), do not re-request it.
        if let Some(waited) = &ctx.vars.state.stats_load_waited_items {
            hist_needed_items.retain(|it| !waited.contains(&it.table_item_id));
        }
        // expandStatsNeededColumnsForStaticPruning: EXC.B1 (static partition pruning not ported).
        if hist_needed_items.is_empty() {
            return Ok((plan, plan_changed));
        }
        if sync_load_enabled {
            if ctx.vars.stmt_ctx().is_sync_stats_failed {
                return Ok((plan, plan_changed));
            }
            request_load_stats(ctx, &hist_needed_items, sync_wait)?;
            return Ok((plan, plan_changed));
        }
        for item in hist_needed_items {
            AsyncLoadHistogramNeededItems.insert(item.table_item_id, item.full_load);
        }
        Ok((plan, plan_changed))
    }

    /// Name implements the base.LogicalOptRule.<1st> interface.
    // go: CollectPredicateColumnsPoint.Name L1
    fn name(&self) -> &'static str {
        "collect_predicate_columns_point"
    }
}

impl CollectPredicateColumnsPoint {
    /// markAtLeastOneFullStatsLoadForEachTable marks at least one full stats load for each table.
    // go: CollectPredicateColumnsPoint.markAtLeastOneFullStatsLoadForEachTable L1
    fn mark_at_least_one_full_stats_load_for_each_table(
        &self,
        ctx: &PlanCtx<'_>,
        visited_phys_tbl_ids: &HashSet<i64>,
        tbl_id2_tbl_info: &HashMap<i64, Arc<TableInfo>>,
        predicate_cols: &mut HashMap<TableItemID, bool>,
        hist_needed: bool,
    ) {
        let Some(stats_handle) = ctx.stats_handle.as_deref() else {
            return;
        };
        let mut phys_tbl_ids_with_needed_cols: HashSet<i64> = HashSet::new();
        for (needed_col, &full_load) in predicate_cols.iter() {
            if !full_load {
                continue;
            }
            let Some(tbl_info) = tbl_id2_tbl_info.get(&needed_col.table_id) else {
                continue;
            };
            let table_stats = stats_handle.get_physical_table_stats(tbl_info.id, tbl_info);
            if table_stats.hist_coll.pseudo {
                continue;
            }
            let has_analyzed = table_stats
                .col_and_idx_existence_map
                .as_ref()
                .is_some_and(|m| m.has_analyzed(needed_col.id, needed_col.is_index));
            if !has_analyzed {
                continue;
            }
            phys_tbl_ids_with_needed_cols.insert(needed_col.table_id);
        }
        for &physical_tbl_id in visited_phys_tbl_ids {
            let Some(tbl) = tbl_id2_tbl_info.get(&physical_tbl_id) else {
                continue;
            };
            if phys_tbl_ids_with_needed_cols.contains(&physical_tbl_id) {
                continue;
            }
            let tbl_stats = stats_handle.get_physical_table_stats(tbl.id, tbl);
            if tbl_stats.hist_coll.pseudo {
                continue;
            }
            let mut col_to_trigger_load: Option<TableItemID> = None;
            for col in tbl.columns.as_deref().unwrap_or(&[]) {
                let has_analyzed = tbl_stats
                    .col_and_idx_existence_map
                    .as_ref()
                    .is_some_and(|m| m.has_analyzed(col.id, false));
                if col.state != StatePublic
                    || (col.is_generated() && !col.generated_stored)
                    || !has_analyzed
                {
                    continue;
                }
                if let Some(col_stats) = tbl_stats.get_col(col.id)
                    && col_stats.is_full_load()
                {
                    col_to_trigger_load = None;
                    break;
                }
                col_to_trigger_load = Some(TableItemID {
                    table_id: physical_tbl_id,
                    id: col.id,
                    is_index: false,
                    is_sync_load_failed: false,
                });
                break;
            }
            if col_to_trigger_load.is_none() {
                continue;
            }
            for idx in tbl.indices.as_deref().unwrap_or(&[]) {
                if idx.state != StatePublic || idx.mv_index {
                    continue;
                }
                if let Some(idx_stats) = tbl_stats.get_idx(idx.id)
                    && idx_stats.is_full_load()
                {
                    col_to_trigger_load = None;
                    break;
                }
            }
            let Some(col_item) = col_to_trigger_load else {
                continue;
            };
            if hist_needed {
                predicate_cols.insert(col_item, true);
            } else {
                AsyncLoadHistogramNeededItems.insert(col_item, true);
            }
        }
    }
}

/// SyncWaitStatsLoadPoint sync-wait for stats load point.
#[derive(Clone, Copy, Debug)]
pub struct SyncWaitStatsLoadPoint;

impl LogicalOptRule for SyncWaitStatsLoadPoint {
    /// Optimize implements the base.LogicalOptRule.<0th> interface.
    // go: SyncWaitStatsLoadPoint.Optimize L1
    fn optimize(
        &self,
        ctx: &mut PlanCtx<'_>,
        plan: PlanId,
        _opt: &LogicalOptimizeOp,
    ) -> Result<(PlanId, bool), Error> {
        let plan_changed = false;
        debug_assert!(
            !ctx.vars.in_restricted_sql
                || (ctx.vars.in_restricted_sql && ctx.vars.internal_sql_scan_user_table),
            "SyncWaitStatsLoadPoint should not be called in restricted SQL mode"
        );
        if ctx.vars.stmt_ctx().is_sync_stats_failed {
            return Ok((plan, plan_changed));
        }
        sync_wait_stats_load(ctx)?;
        Ok((plan, plan_changed))
    }

    /// Name implements the base.LogicalOptRule.<1st> interface.
    // go: SyncWaitStatsLoadPoint.Name L1
    fn name(&self) -> &'static str {
        "sync_wait_stats_load_point"
    }
}

/// RequestLoadStats sends load column/index stats requests to stats handle.
// go: RequestLoadStats L1
pub fn request_load_stats(
    ctx: &mut PlanCtx<'_>,
    needed_hist_items: &[StatsLoadItem],
    mut sync_wait: i64,
) -> Result<(), Error> {
    let Some(stats_handle) = ctx.stats_handle.as_ref().map(Arc::clone) else {
        return Ok(());
    };
    let max_execution_time = ctx.vars.get_max_execution_time();
    if max_execution_time > 0 && max_execution_time < sync_wait as u64 {
        sync_wait = max_execution_time as i64;
    }
    let timeout = Duration::from_millis(sync_wait.max(0) as u64);
    let stmt_ctx = ctx.vars.stmt_ctx_mut();
    if let Err(err) = stats_handle.send_load_requests(stmt_ctx, needed_hist_items, timeout) {
        stmt_ctx.is_sync_stats_failed = true;
        if StatsLoadPseudoTimeout.load(Ordering::SeqCst) {
            stmt_ctx
                .plan_cache_tracker
                .set_skip_plan_cache(SKIP_PLAN_CACHE_REASON_SYNC_LOAD_FALLBACK);
            tidb_base::log_err_verbose!(
                tidb_base::structured_log::LogLevel::Warn,
                "RequestLoadStats failed",
                "error" => &err,
            );
            stmt_ctx.append_warning(err);
            return Ok(());
        }
        tidb_base::log_err_verbose!(
            tidb_base::structured_log::LogLevel::Warn,
            "RequestLoadStats failed",
            "error" => &err,
        );
        return Err(err);
    }
    Ok(())
}

/// SyncWaitStatsLoad sync-waits for stats load until timeout.
// go: SyncWaitStatsLoad L1
pub fn sync_wait_stats_load(ctx: &mut PlanCtx<'_>) -> Result<(), Error> {
    let Some(stats_handle) = ctx.stats_handle.as_ref().map(Arc::clone) else {
        return Ok(());
    };
    let async_wait = ctx.vars.state.stats_load_async_wait;
    let stmt_ctx = ctx.vars.stmt_ctx_mut();
    if stmt_ctx.stats_load_needed_items.is_empty() {
        return Ok(());
    }
    // When running inside Session's async compile loop (`stats_load_async_wait`) and at least one
    // waiter has not finished yet, yield to Session via a typed retry sentinel so the wait runs
    // natively via `StatsLoadWaiter::wait_until_async().await` without blocking the worker (#1270).
    if async_wait
        && stmt_ctx
            .stats_load_result_ch
            .iter()
            .any(|w| !w.is_completed())
    {
        return Err(crate::planctx::err_stats_load_needs_async_wait());
    }
    if let Err(err) = stats_handle.sync_wait_stats_load(stmt_ctx) {
        stmt_ctx.is_sync_stats_failed = true;
        if StatsLoadPseudoTimeout.load(Ordering::SeqCst) {
            stmt_ctx
                .plan_cache_tracker
                .set_skip_plan_cache(SKIP_PLAN_CACHE_REASON_SYNC_LOAD_FALLBACK);
            tidb_base::log_err_verbose!(
                tidb_base::structured_log::LogLevel::Warn,
                "SyncWaitStatsLoad failed",
                "error" => &err,
            );
            stmt_ctx.append_warning(err);
            return Ok(());
        }
        tidb_base::log_err_verbose!(
            tidb_base::structured_log::LogLevel::Error,
            "SyncWaitStatsLoad failed",
            "error" => &err,
        );
        return Err(err);
    }
    Ok(())
}

/// CollectDependingVirtualCols collects the virtual columns that directly depend on `needed_items`.
// go: CollectDependingVirtualCols L1
pub fn collect_depending_virtual_cols(
    tbl_id2_tbl: &HashMap<i64, Arc<TableInfo>>,
    needed_items: &[StatsLoadItem],
) -> Vec<StatsLoadItem> {
    let mut generated_cols = Vec::new();
    let mut tbl_id2_needed_col_ids: HashMap<i64, Vec<i64>> =
        HashMap::with_capacity(tbl_id2_tbl.len());
    for item in needed_items {
        if item.table_item_id.is_index {
            continue;
        }
        tbl_id2_needed_col_ids
            .entry(item.table_item_id.table_id)
            .or_default()
            .push(item.table_item_id.id);
    }
    for (tbl_id, col_ids) in tbl_id2_needed_col_ids {
        let Some(tbl) = tbl_id2_tbl.get(&tbl_id) else {
            continue;
        };
        let mut col_name_set: HashSet<String> = HashSet::with_capacity(col_ids.len());
        for col_id in col_ids {
            let name = tbl.find_column_name_by_id(col_id);
            if name.is_empty() {
                continue;
            }
            col_name_set.insert(name);
        }
        for col in tbl.columns.as_deref().unwrap_or(&[]) {
            if col.state != StatePublic || !col.is_virtual_generated() {
                continue;
            }
            if col_name_set.contains(&col.name.l) {
                continue;
            }
            if let Some(deps) = &col.dependences {
                for dep_col in deps.keys() {
                    if col_name_set.contains(dep_col) {
                        generated_cols.push(StatsLoadItem {
                            table_item_id: TableItemID {
                                table_id: tbl_id,
                                id: col.id,
                                is_index: false,
                                is_sync_load_failed: false,
                            },
                            full_load: true,
                        });
                        break;
                    }
                }
            }
        }
    }
    generated_cols
}

/// collectSyncIndices collects public indexes containing any column in `hist_needed_columns`
/// whose stats are not fully loaded and which were not pruned.
// go: collectSyncIndices L1
fn collect_sync_indices(
    ctx: &PlanCtx<'_>,
    hist_needed_columns: &[StatsLoadItem],
    tbl_id2_tbl: &HashMap<i64, Arc<TableInfo>>,
    kept_index_ids: &HashMap<i64, HashSet<i64>>,
) -> HashSet<TableItemID> {
    let mut hist_needed_indices = HashSet::new();
    let Some(stats) = ctx.stats_handle.as_deref() else {
        return hist_needed_indices;
    };
    for column in hist_needed_columns {
        if column.table_item_id.is_index {
            continue;
        }
        let Some(tbl) = tbl_id2_tbl.get(&column.table_item_id.table_id) else {
            continue;
        };
        let col_name = tbl.find_column_name_by_id(column.table_item_id.id);
        if col_name.is_empty() {
            continue;
        }
        for idx in tbl.indices.as_deref().unwrap_or(&[]) {
            if idx.state != StatePublic {
                continue;
            }
            if idx.find_column_by_name(&col_name).is_some() {
                let idx_id = idx.id;
                if !kept_index_ids.is_empty()
                    && let Some(table_kept_indexes) =
                        kept_index_ids.get(&column.table_item_id.table_id)
                    && !table_kept_indexes.contains(&idx_id)
                {
                    continue;
                }
                let tbl_stats = stats.get_physical_table_stats(tbl.id, tbl);
                if tbl_stats.hist_coll.pseudo {
                    continue;
                }
                let (_, load_needed) = tbl_stats.index_is_load_needed(idx_id);
                if !load_needed {
                    continue;
                }
                hist_needed_indices.insert(TableItemID {
                    table_id: column.table_item_id.table_id,
                    id: idx_id,
                    is_index: true,
                    is_sync_load_failed: false,
                });
            }
        }
    }
    hist_needed_indices
}

// go: collectHistNeededItems L1
fn collect_hist_needed_items(
    hist_needed_columns: &[StatsLoadItem],
    hist_needed_indices: &HashSet<TableItemID>,
) -> Vec<StatsLoadItem> {
    let mut hist_needed_items =
        Vec::with_capacity(hist_needed_columns.len() + hist_needed_indices.len());
    hist_needed_items.extend_from_slice(hist_needed_columns);
    for idx in hist_needed_indices {
        hist_needed_items.push(StatsLoadItem {
            table_item_id: idx.clone(),
            full_load: true,
        });
    }
    hist_needed_items
}

/// pruneIndexesForAllDataSources prunes indexes for all DataSource nodes in the plan tree.
/// It returns a map of tableID -> set of kept index IDs (indexes that remain after pruning).
// go: CollectPredicateColumnsPoint.pruneIndexesForAllDataSources L1 [M-PLAN]
fn prune_indexes_for_all_data_sources(
    ctx: &mut PlanCtx<'_>,
    plan: PlanId,
) -> HashMap<i64, HashSet<i64>> {
    let mut kept_index_ids = HashMap::new();
    collect_and_prune_data_sources(ctx, plan, &mut kept_index_ids);
    kept_index_ids
}

/// collectAndPruneDataSources recursively finds all DataSource nodes and prunes their
/// indexes. `LogicalIndexScan` / `LogicalTableScan` are built only by the old cascades
/// planner (exception B3).
// go: CollectPredicateColumnsPoint.collectAndPruneDataSources L1 [M-PLAN]
fn collect_and_prune_data_sources(
    ctx: &mut PlanCtx<'_>,
    plan: PlanId,
    kept_index_ids: &mut HashMap<i64, HashSet<i64>>,
) {
    if ctx.arena.get(plan).kind() == LogicalKind::DataSource {
        crate::arena::with_detached(ctx, plan, |node, ctx| {
            let ds = node
                .as_any_mut()
                .downcast_mut::<DataSource>()
                .expect("DataSource");
            prune_indexes_for_data_source(ds, ctx, kept_index_ids);
        });
    }

    let children = ctx.arena.get(plan).children().to_vec();
    for child in children {
        collect_and_prune_data_sources(ctx, child, kept_index_ids);
    }
}

/// pruneIndexesForDataSource prunes indexes for a single DataSource if needed.
// go: pruneIndexesForDataSource L1 [M-PLAN]
fn prune_indexes_for_data_source(
    ds: &mut DataSource,
    ctx: &PlanCtx<'_>,
    kept_index_ids: &mut HashMap<i64, HashSet<i64>>,
) {
    let mut threshold = ctx.vars.opt_index_prune_threshold as isize;
    // Early return if pruning is disabled (threshold < 0)
    if threshold < 0 {
        return;
    }
    // if ds.AllPossibleAccessPaths == nil { ds.AllPossibleAccessPaths = ds.PossibleAccessPaths }:
    // the builder always sets both.
    // If we have only one path, we don't need to prune indexes.
    if ds.all_possible_access_paths.len() <= 1 {
        return;
    }
    // If threshold = 0, we should only prune indexes with score == 0.
    // Set threshold to the original number of paths as the logic
    // will keep all indexes (up to the threshold) with score > 0.
    if threshold == 0 {
        threshold = ds.all_possible_access_paths.len() as isize;
    }

    // Prune indexes
    let mut paths = std::mem::take(&mut ds.all_possible_access_paths);
    let interesting = ds.interesting_columns.clone();
    let kept = crate::core::rule::rule_prune_indexes::prune_indexes_by_where_and_order(
        ds,
        ctx,
        &mut paths,
        &interesting,
        threshold,
    );

    // Extract kept index IDs directly from the pruned paths
    let mut table_kept_indexes = HashSet::new();
    for &i in &kept {
        let path = &paths[i];
        if !path.is_table_path()
            && let Some(index) = &path.index
        {
            table_kept_indexes.insert(index.id);
        }
        // Also keep common-handle primary index from table paths
        // Table paths for common-handle tables store the primary index in path.Index
        // TODO: Consider later pruning the common-handle primary index when
        // fillIndexPath is called - when more information is available.
        if path.is_table_path()
            && path.is_common_handle_path
            && let Some(index) = &path.index
        {
            table_kept_indexes.insert(index.id);
        }
    }

    // Only update if pruning actually occurred (paths changed)
    if kept.len() < paths.len() {
        // Union kept indexes instead of overwriting, to handle cases where the same physical table
        // appears multiple times (e.g., self-joins, repeated subqueries). Each alias may keep different
        // indexes, and we need to load stats for all indexes kept by any alias.
        kept_index_ids
            .entry(ds.physical_table_id)
            .or_default()
            .extend(table_kept_indexes);
        let pruned: Vec<_> = kept.iter().map(|&i| paths[i].clone_path()).collect();
        // Make a copy for PossibleAccessPaths to avoid sharing the same slice
        ds.possible_access_paths = pruned.iter().map(|p| p.clone_path()).collect();
        ds.all_possible_access_paths = pruned;
    } else {
        // The function may have written IsSingleScan (Go's shared paths): the possible
        // paths share them.
        for (pp, p) in ds.possible_access_paths.iter_mut().zip(&paths) {
            pp.is_single_scan = p.is_single_scan;
        }
        ds.all_possible_access_paths = paths;
    }
}

/// recordTableRuntimeStats records the statistics of the visited tables into
/// `StmtCtx.TableStats` for the plan replayer capture. A value is the table's
/// `Option<Arc<tidb_statistics::Table>>` (Go's `*statistics.Table` in an `any`, which may be
/// nil). A boundary of the lookup (see [`record_single_table_runtime_stats`]) is returned;
/// other errors are logged as Go does.
// go: recordTableRuntimeStats L1
pub fn record_table_runtime_stats(ctx: &mut PlanCtx<'_>, tbls: &HashSet<i64>) -> Result<(), Error> {
    // tblStats == nil: the Rust map always exists.
    let mut tbl_stats = std::mem::take(&mut ctx.vars.stmt_ctx_mut().table_stats);
    for &tbl_id in tbls {
        let (tbl_json_stats, skip) = match record_single_table_runtime_stats(ctx, tbl_id) {
            Ok(r) => r,
            // A boundary of the lookup is not Go's error: the statement stops here.
            Err(err) if tidb_base::blocked::blocked_by(&err).is_some() => {
                ctx.vars.stmt_ctx_mut().table_stats = tbl_stats;
                return Err(err);
            }
            Err(err) => {
                tidb_base::log_warn!(
                    "record table json stats failed",
                    "tblID" => tbl_id,
                    "error" => &err,
                );
                (None, false)
            }
        };
        if tbl_json_stats.is_none() && !skip {
            tidb_base::log_warn!(
                "record table json stats failed due to empty",
                "tblID" => tbl_id,
            );
        }
        let value: Arc<dyn std::any::Any + Send + Sync> = Arc::new(tbl_json_stats);
        tbl_stats.insert(tbl_id, value);
    }
    ctx.vars.stmt_ctx_mut().table_stats = tbl_stats;
    Ok(())
}

/// recordSingleTableRuntimeStats: the statistics of one visited table, and whether a missing
/// one is expected (a temporary table has none).
// go: recordSingleTableRuntimeStats L1
fn record_single_table_runtime_stats(
    ctx: &PlanCtx<'_>,
    tbl_id: i64,
) -> Result<(Option<Arc<tidb_statistics::Table>>, bool), Error> {
    // Go: pkg/planner/core/rule_collect_plan_stats.go:552 (`sctx.GetDomainInfoSchema()`)
    if let Some(accessor) = &ctx.domain_accessor {
        accessor.note_domain_info_schema_access();
    }
    let Some(is) = &ctx.domain_info_schema else {
        return Ok((None, false));
    };
    let Some(table_info) = is.table_by_id(tbl_id)? else {
        return Ok((None, false));
    };
    let stats = if let Some(stats_handle) = ctx.stats_handle.as_deref() {
        stats_handle.get_physical_table_stats(table_info.id, &table_info)
    } else {
        let mut s = tidb_statistics::table::pseudo_table(&table_info, false, false);
        s.hist_coll.physical_id = table_info.id;
        Arc::new(s)
    };
    // Skip the warning if the table is a temporary table because the temporary table doesn't have stats.
    let skip = table_info.temp_table_type != tidb_model::TempTableNone;
    Ok((Some(stats), skip))
}

#[cfg(test)]
mod tests {
    use tidb_model::TableInfo;
    use tidb_parser::model::CIStr;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

    use super::*;
    use crate::core::plan_cache_utils::InfoSchemaLookup;

    struct Acc;

    impl GlobalVarAccessor for Acc {
        fn get_global_sys_var(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
            Ok(String::new())
        }
        fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
            Ok(())
        }
    }

    /// A domain InfoSchema with the given tables.
    struct Tables(Vec<Arc<TableInfo>>);

    impl InfoSchemaLookup for Tables {
        fn table_by_name(&self, _: &CIStr, _: &CIStr) -> Result<Arc<TableInfo>, Error> {
            Err(Error::plain("not used"))
        }
        fn table_by_id(&self, id: i64) -> Result<Option<Arc<TableInfo>>, Error> {
            Ok(self.0.iter().find(|t| t.id == id).map(Arc::clone))
        }
        fn schema_name_by_id(&self, _: i64) -> Option<CIStr> {
            None
        }
        fn schema_meta_version(&self) -> i64 {
            1
        }
        fn snapshot(&self) -> Arc<dyn InfoSchemaLookup> {
            Arc::new(Tables(self.0.clone()))
        }
    }

    fn stats_of(vars: &SessionVars, id: i64) -> Option<Arc<tidb_statistics::Table>> {
        vars.stmt_ctx().table_stats[&id]
            .downcast_ref::<Option<Arc<tidb_statistics::Table>>>()
            .expect("Option<Arc<Table>>")
            .clone()
    }

    /// recordTableRuntimeStats: each visited table gets the nil statistics handle's pseudo
    /// table with its physical id (a temporary table too, whose missing statistics are
    /// expected); a table the domain does not have gets nil; entries already in
    /// `StmtCtx.TableStats` stay.
    #[test]
    fn record_table_runtime_stats_records_pseudo_tables() {
        let t = |id: i64, temp| {
            Arc::new(TableInfo {
                id,
                name: CIStr::new("t"),
                temp_table_type: temp,
                ..Default::default()
            })
        };
        let mut vars = SessionVars::new(Box::new(Acc));
        let old: Arc<dyn std::any::Any + Send + Sync> = Arc::new(0);
        vars.stmt_ctx_mut().table_stats.insert(1, old);
        let mut ctx = PlanCtx::new(
            &mut vars,
            tidb_sessionctx::exprstatic::new_expr_context(Vec::new()),
        );
        ctx.domain_info_schema = Some(Arc::new(Tables(vec![
            t(10, tidb_model::TempTableNone),
            t(11, tidb_model::TempTableGlobal),
        ])));
        let tbls: HashSet<i64> = [10, 11, 12].into_iter().collect();
        record_table_runtime_stats(&mut ctx, &tbls).unwrap();
        assert!(
            record_single_table_runtime_stats(&ctx, 11).unwrap().1,
            "a temporary table skips the warning"
        );
        assert!(!record_single_table_runtime_stats(&ctx, 12).unwrap().1);

        // Without a domain there is no table to find.
        ctx.domain_info_schema = None;
        assert!(
            record_single_table_runtime_stats(&ctx, 10)
                .unwrap()
                .0
                .is_none()
        );

        assert_eq!(vars.stmt_ctx().table_stats.len(), 4);
        assert!(vars.stmt_ctx().table_stats.contains_key(&1));
        for id in [10, 11] {
            let s = stats_of(&vars, id).expect("the pseudo table");
            assert!(s.hist_coll.pseudo);
            assert_eq!(s.hist_coll.physical_id, id);
        }
        assert!(stats_of(&vars, 12).is_none());
    }
}
