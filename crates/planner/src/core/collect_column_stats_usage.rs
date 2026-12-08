//! go-file: pkg/planner/core/collect_column_stats_usage.go
//!
//! The column statistics usage of a logical plan (block D10.2): the predicate columns of
//! every table and the interesting columns of every DataSource, which the index pruning of
//! the statistics loading point reads (`DataSource.InterestingColumns`, then
//! `PruneIndexesByWhereAndOrder`).
//!
//! The operators of the walk are the ported ones (DataSource, Selection, Projection, Sort,
//! TopN, Limit, TableDual, Aggregation, Window, Join); applies, unions and CTEs are not ported
//! (their arms come with the operators). The predicate columns are collected as Go does, but
//! nothing reads them: the statistics usage record (`UpdateColStatsUsage`) and the loading
//! are the statistics cache (D11.2), which the new stack does not have.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use tidb_expression::util::{
    extract_columns, extract_columns_and_cor_columns_from_expressions,
    extract_columns_from_expressions,
};
use tidb_expression::{Column, ExprRef};
use tidb_parser::ast::funcs as ast_funcs;

use crate::arena::PlanId;
use crate::base::{LogicalKind, LogicalPlan};
use crate::logicalop::{
    DataSource, LogicalAggregation, LogicalApply, LogicalJoin, LogicalProjection, LogicalSelection,
    LogicalSort, LogicalTopN, LogicalUnionAll, LogicalWindow,
};
use crate::planctx::PlanCtx;

/// `model.TableItemID` without its load-failure flag (the map key of Go's predicate
/// columns: table id, column or index id, whether it is an index).
pub type TableItemKey = (i64, i64, bool);

/// columnStatsUsageCollector collects predicate columns and/or histogram-needed columns from logical plan.
/// Predicate columns are the columns whose statistics are utilized when making query plans, which usually occur in where conditions, join conditions and so on.
/// Histogram-needed columns are the columns whose histograms are utilized when making query plans, which usually occur in the conditions pushed down to DataSource.
/// The set of histogram-needed columns is the subset of that of predicate columns.
struct ColumnStatsUsageCollector {
    /// predicateCols records predicate columns (the value: whether full statistics are needed).
    predicate_cols: HashMap<TableItemKey, bool>,
    /// colMap maps expression.Column.UniqueID to the table columns whose statistics may be utilized to calculate statistics of the column.
    /// It is used for collecting predicate columns.
    /// For example, in `select count(distinct a, b) as e from t`, the count of column `e` is calculated as `max(ndv(t.a), ndv(t.b))` if
    /// we don't know `ndv(t.a, t.b)`(see (*LogicalAggregation).DeriveStats and getColsNDV for details). So when calculating the statistics
    /// of column `e`, we may use the statistics of column `t.a` and `t.b`.
    col_map: HashMap<i64, HashSet<TableItemKey>>,
    /// visitedPhysTblIDs all ds.PhysicalTableID that have been visited.
    /// It's always collected, even if histogram-needed columns are not collected.
    visited_phys_tbl_ids: HashSet<i64>,
    /// visitedtbls indicates the visited table (Go's `collectVisitedTable` indicates whether
    /// to collect visited table: here `Some`).
    visitedtbls: Option<HashSet<i64>>,
    /// tblID2PartitionIDs is used for tables with static pruning mode.
    tbl_id2_partition_ids: HashMap<i64, Vec<i64>>,
    /// interestingColsByDS tracks all columns of interest for index pruning (WHERE + JOIN + ORDERING)
    /// (Go keys it by the DataSource pointer; here the arena id.)
    interesting_cols_by_ds: Option<HashMap<PlanId, Vec<Arc<Column>>>>,
    /// Temporary storage for deduplication
    col_set: HashSet<i64>,
}

// go: newColumnStatsUsageCollector L1
fn new_column_stats_usage_collector(
    enabled_plan_capture: bool,
    collect_index_pruning_cols: bool,
) -> ColumnStatsUsageCollector {
    ColumnStatsUsageCollector {
        predicate_cols: HashMap::new(),
        col_map: HashMap::new(),
        visited_phys_tbl_ids: HashSet::new(),
        visitedtbls: enabled_plan_capture.then(HashSet::new),
        tbl_id2_partition_ids: HashMap::new(),
        interesting_cols_by_ds: collect_index_pruning_cols.then(HashMap::new),
        col_set: HashSet::new(),
    }
}

/// `filter.IsSystemSchema` (`pkg/util/filter/schema.go`): the system databases.
// go: pkg/util/filter/schema.go IsSystemSchema L1
pub fn is_system_schema(schema: &str) -> bool {
    matches!(
        schema.to_uppercase().as_str(),
        "DM_HEARTBEAT"
            | "SYS"
            | "MYSQL"
            | "INFORMATION_SCHEMA"
            | "INSPECTION_SCHEMA"
            | "PERFORMANCE_SCHEMA"
            | "METRICS_SCHEMA"
    )
}

impl ColumnStatsUsageCollector {
    // go: columnStatsUsageCollector.addPredicateColumn L1
    fn add_predicate_column(&mut self, col: &Column, need_full_stats: bool) {
        let Some(tbl_col_ids) = self.col_map.get(&col.unique_id) else {
            // It may happen if some leaf of logical plan is LogicalMemTable/LogicalShow/LogicalShowDDLJobs.
            return;
        };
        for tbl_col_id in tbl_col_ids {
            let found = self.predicate_cols.get(tbl_col_id).copied();
            // It's already marked as full stats. Skip it.
            if found == Some(true) {
                continue;
            }
            // If it's found and marked as meta stats, and the passed mark this time is also meta stats. Skip it.
            if found == Some(false) && !need_full_stats {
                continue;
            }
            self.predicate_cols.insert(*tbl_col_id, need_full_stats);
        }
    }

    // go: columnStatsUsageCollector.addPredicateColumnsFromExpressions L1
    fn add_predicate_columns_from_expressions(&mut self, list: &[ExprRef], need_full_stats: bool) {
        let cols = extract_columns_and_cor_columns_from_expressions(Vec::new(), list);
        for col in &cols {
            self.add_predicate_column(col, need_full_stats);
        }
    }

    // go: columnStatsUsageCollector.updateColMap L1
    fn update_col_map(&mut self, col: &Column, related_cols: &[Arc<Column>]) {
        let mut ids = self.col_map.remove(&col.unique_id).unwrap_or_default();
        for related_col in related_cols {
            // (A related column that is the column itself adds its own ids: nothing.)
            let Some(tbl_col_ids) = self.col_map.get(&related_col.unique_id) else {
                // It may happen if some leaf of logical plan is LogicalMemTable/LogicalShow/LogicalShowDDLJobs.
                continue;
            };
            ids.extend(tbl_col_ids.iter().copied());
        }
        self.col_map.insert(col.unique_id, ids);
    }

    // go: columnStatsUsageCollector.updateColMapFromExpressions L1
    fn update_col_map_from_expressions(&mut self, col: &Column, list: &[ExprRef]) {
        let related = extract_columns_and_cor_columns_from_expressions(Vec::new(), list);
        self.update_col_map(col, &related);
    }

    // go: columnStatsUsageCollector.collectPredicateColumnsForDataSource L1 [M-PLAN]
    fn collect_predicate_columns_for_data_source(&mut self, ctx: &PlanCtx<'_>, ds: &DataSource) {
        // Skip all system tables.
        if is_system_schema(&ds.db_name.l) {
            return;
        }
        // For partition tables, no matter whether it is static or dynamic pruning mode, we use table ID rather than partition ID to
        // set TableColumnID.TableID. In this way, we keep the set of predicate columns consistent between different partitions and global table.
        let tbl_id = ds.table_info.id;
        if let Some(visitedtbls) = &mut self.visitedtbls {
            visitedtbls.insert(tbl_id);
        }
        self.visited_phys_tbl_ids.insert(tbl_id);
        if tbl_id != ds.physical_table_id {
            self.tbl_id2_partition_ids
                .entry(tbl_id)
                .or_default()
                .push(ds.physical_table_id);
        }
        for col in &ds.schema(&ctx.arena).columns {
            // Internal pseudo columns (for example, _tidb_rowid with ID -1) don't have persisted stats.
            // Skip them when collecting predicate/histogram-needed columns.
            if col.id <= 0 {
                continue;
            }
            let tbl_col_id: TableItemKey = (tbl_id, col.id, false);
            self.col_map
                .insert(col.unique_id, HashSet::from([tbl_col_id]));
        }
        // We should use `PushedDownConds` here. `AllConds` is used for partition pruning, which doesn't need stats.
        self.add_predicate_columns_from_expressions(&ds.pushed_down_conds, true);
        // Note: Interesting columns (WHERE + JOIN + ORDERING) for index pruning are collected during the same traversal
        // in collectFromPlan via collectInterestingColumnsForDataSource method.
    }

    /// collectInterestingColumnsForDataSource collects all interesting columns (WHERE + JOIN + ORDERING + GROUP BY) for a DataSource.
    // go: columnStatsUsageCollector.collectInterestingColumnsForDataSource L1 [M-PLAN]
    fn collect_interesting_columns_for_data_source(
        &mut self,
        ctx: &PlanCtx<'_>,
        p: PlanId,
        ds: &DataSource,
        accumulated_join_cols: &[Arc<Column>],
        accumulated_ordering_cols: &[Arc<Column>],
    ) {
        // Clear the map for reuse instead of allocating a new one
        self.col_set.clear();
        let mut all_cols: Vec<Arc<Column>> = Vec::new();
        let schema = ds.schema(&ctx.arena);

        // Collect WHERE columns from local filter predicates
        let mut all_conds: Vec<ExprRef> =
            Vec::with_capacity(ds.pushed_down_conds.len() + ds.all_conds.len());
        all_conds.extend(ds.pushed_down_conds.iter().map(Arc::clone));
        all_conds.extend(ds.all_conds.iter().map(Arc::clone));

        for cond in &all_conds {
            let cond_cols = extract_columns(cond);
            // Only keep columns from this DataSource (local WHERE conditions)
            let all_local = cond_cols.iter().all(|col| schema.contains(col));
            if all_local {
                for col in cond_cols {
                    if self.col_set.insert(col.unique_id) {
                        all_cols.push(col);
                    }
                }
            }
        }

        // Add join columns, then ordering columns
        for col in accumulated_join_cols
            .iter()
            .chain(accumulated_ordering_cols)
        {
            if schema.contains(col) && self.col_set.insert(col.unique_id) {
                all_cols.push(Arc::clone(col));
            }
        }

        if let Some(m) = &mut self.interesting_cols_by_ds {
            m.insert(p, all_cols);
        }
    }

    // go: columnStatsUsageCollector.collectPredicateColumnsForJoin L1
    fn collect_predicate_columns_for_join(&mut self, p: &LogicalJoin) {
        // The only schema change is merging two schemas so there is no new column.
        // Assume statistics of all the columns in EqualConditions/LeftConditions/RightConditions/OtherConditions are needed.
        let mut exprs = Vec::with_capacity(
            p.equal_conditions.len()
                + p.left_conditions.len()
                + p.right_conditions.len()
                + p.other_conditions.len(),
        );
        for cond in &p.equal_conditions {
            exprs.push(Arc::clone(cond));
        }
        for cond in &p.left_conditions {
            exprs.push(Arc::clone(cond));
        }
        for cond in &p.right_conditions {
            exprs.push(Arc::clone(cond));
        }
        for cond in &p.other_conditions {
            exprs.push(Arc::clone(cond));
        }
        // Currently, join predicates only need meta info like NDV.
        self.add_predicate_columns_from_expressions(&exprs, false);
    }

    // go: columnStatsUsageCollector.collectPredicateColumnsForUnionAll L1 [M-PLAN]
    fn collect_predicate_columns_for_union_all(&mut self, ctx: &PlanCtx<'_>, p: &LogicalUnionAll) {
        // statistics of the ith column of UnionAll come from statistics of the ith column of each child.
        let children = p.children();
        let schemas: Vec<_> = children
            .iter()
            .map(|&ch| ctx.arena.get(ch).schema(&ctx.arena))
            .collect();
        let mut related_cols = Vec::with_capacity(children.len());
        for (i, col) in p.schema(&ctx.arena).columns.iter().enumerate() {
            related_cols.clear();
            for schema in &schemas {
                related_cols.push(Arc::clone(&schema.columns[i]));
            }
            self.update_col_map(col, &related_cols);
        }
    }

    /// collectFromPlan will dive into the tree to collect base column stats usage, in this
    /// process we also make the use of the dive process down to passing the parent
    /// operator's column groups requirement to notify the underlying datasource to maintain
    /// the possible group ndv. accumulatedJoinCols and accumulatedOrderingCols (which
    /// includes GROUP BY columns) are propagated down the tree for index pruning.
    ///
    /// The operators that are not ported (applies, unions, CTEs, the old cascades scans)
    /// have no arm; their arms come with them.
    // go: columnStatsUsageCollector.collectFromPlan L2 (the arms of the operators not ported yet come with them)
    fn collect_from_plan(
        &mut self,
        ctx: &PlanCtx<'_>,
        asked_col_groups: &[Vec<Arc<Column>>],
        lp: PlanId,
        accumulated_join_cols: &[Arc<Column>],
        accumulated_ordering_cols: &[Arc<Column>],
    ) {
        let node = ctx.arena.get(lp);
        // derive the new current op's new asked column groups accordingly.
        let cur_col_groups = node.extract_col_groups(&ctx.arena, asked_col_groups);

        // Track columns for index pruning as we traverse
        let mut current_join_cols = accumulated_join_cols.to_vec();
        let mut current_ordering_cols = accumulated_ordering_cols.to_vec();

        // Extract join and ordering columns from this node before visiting children
        if self.interesting_cols_by_ds.is_some() {
            match node.kind() {
                LogicalKind::Join => {
                    let x = node
                        .as_any()
                        .downcast_ref::<LogicalJoin>()
                        .expect("LogicalJoin");
                    // Extract join columns from EqualConditions and OtherConditions
                    current_join_cols.extend(extract_columns_from_expressions(
                        Vec::new(),
                        &x.equal_conditions,
                        None,
                    ));
                    current_join_cols.extend(extract_columns_from_expressions(
                        Vec::new(),
                        &x.other_conditions,
                        None,
                    ));
                }
                LogicalKind::Apply => {
                    let x = node
                        .as_any()
                        .downcast_ref::<LogicalApply>()
                        .expect("LogicalApply");
                    current_join_cols.extend(extract_columns_from_expressions(
                        Vec::new(),
                        &x.join.equal_conditions,
                        None,
                    ));
                    current_join_cols.extend(extract_columns_from_expressions(
                        Vec::new(),
                        &x.join.other_conditions,
                        None,
                    ));
                }
                LogicalKind::Sort => {
                    let x = node
                        .as_any()
                        .downcast_ref::<LogicalSort>()
                        .expect("LogicalSort");
                    for item in &x.by_items {
                        current_ordering_cols.extend(extract_columns(&item.expr));
                    }
                }
                LogicalKind::TopN => {
                    let x = node
                        .as_any()
                        .downcast_ref::<LogicalTopN>()
                        .expect("LogicalTopN");
                    for item in &x.by_items {
                        current_ordering_cols.extend(extract_columns(&item.expr));
                    }
                }
                LogicalKind::Window => {
                    let x = node
                        .as_any()
                        .downcast_ref::<LogicalWindow>()
                        .expect("LogicalWindow");
                    for item in &x.order_by {
                        current_ordering_cols.push(Arc::clone(&item.col));
                    }
                }
                LogicalKind::Aggregation => {
                    let x = node
                        .as_any()
                        .downcast_ref::<LogicalAggregation>()
                        .expect("LogicalAggregation");
                    // GROUP BY columns benefit from indexes (similar to ordering)
                    current_ordering_cols = extract_columns_from_expressions(
                        current_ordering_cols,
                        &x.group_by_items,
                        None,
                    );
                    // MIN/MAX aggregates can benefit from ordered indexes
                    for agg_func in &x.agg_funcs {
                        if agg_func.base.name == ast_funcs::AggFuncMin
                            || agg_func.base.name == ast_funcs::AggFuncMax
                        {
                            current_ordering_cols = extract_columns_from_expressions(
                                current_ordering_cols,
                                &agg_func.base.args,
                                None,
                            );
                        }
                    }
                }
                _ => {}
            }
        }

        for &child in node.children() {
            // passing the new asked column groups down, along with accumulated join/ordering columns
            self.collect_from_plan(
                ctx,
                &cur_col_groups,
                child,
                &current_join_cols,
                &current_ordering_cols,
            );
        }

        match node.kind() {
            LogicalKind::DataSource => {
                let x = node
                    .as_any()
                    .downcast_ref::<DataSource>()
                    .expect("DataSource");
                self.collect_predicate_columns_for_data_source(ctx, x);
                // Collect all interesting columns (WHERE + JOIN + ORDERING) for index pruning
                if self.interesting_cols_by_ds.is_some() {
                    self.collect_interesting_columns_for_data_source(
                        ctx,
                        lp,
                        x,
                        &current_join_cols,
                        &current_ordering_cols,
                    );
                }
            }
            LogicalKind::Projection => {
                let x = node
                    .as_any()
                    .downcast_ref::<LogicalProjection>()
                    .expect("LogicalProjection");
                // Schema change from children to self.
                let schema = x.schema(&ctx.arena);
                for (i, expr) in x.exprs.iter().enumerate() {
                    self.update_col_map_from_expressions(
                        &schema.columns[i],
                        std::slice::from_ref(expr),
                    );
                }
            }
            LogicalKind::Selection => {
                let x = node
                    .as_any()
                    .downcast_ref::<LogicalSelection>()
                    .expect("LogicalSelection");
                // Though the conditions in LogicalSelection are complex conditions which cannot be pushed down to DataSource, we still
                // regard statistics of the columns in the conditions as needed.
                self.add_predicate_columns_from_expressions(&x.conditions, false);
            }
            LogicalKind::Aggregation => {
                let x = node
                    .as_any()
                    .downcast_ref::<LogicalAggregation>()
                    .expect("LogicalAggregation");
                // Just assume statistics of all the columns in GroupByItems are needed.
                self.add_predicate_columns_from_expressions(&x.group_by_items, false);
                // Schema change from children to self.
                let schema = x.schema(&ctx.arena);
                for (i, agg_func) in x.agg_funcs.iter().enumerate() {
                    self.update_col_map_from_expressions(&schema.columns[i], &agg_func.base.args);
                }
            }
            LogicalKind::Window => {
                let x = node
                    .as_any()
                    .downcast_ref::<LogicalWindow>()
                    .expect("LogicalWindow");
                // Statistics of the columns in LogicalWindow.PartitionBy are used in optimizeByShuffle4Window.
                // We don't use statistics of the columns in LogicalWindow.OrderBy currently.
                for item in &x.partition_by {
                    self.add_predicate_column(&item.col, false);
                }
                // Schema change from children to self.
                let window_columns = x.get_window_result_columns(&ctx.arena);
                for (i, col) in window_columns.iter().enumerate() {
                    self.update_col_map_from_expressions(col, &x.window_func_descs[i].base.args);
                }
            }
            LogicalKind::Join => {
                let x = node
                    .as_any()
                    .downcast_ref::<LogicalJoin>()
                    .expect("LogicalJoin");
                self.collect_predicate_columns_for_join(x);
            }
            LogicalKind::Apply => {
                let x = node
                    .as_any()
                    .downcast_ref::<LogicalApply>()
                    .expect("LogicalApply");
                self.collect_predicate_columns_for_join(&x.join);
                // Assume statistics of correlated columns are needed.
                // Correlated columns can be found in LogicalApply.Children()[0].Schema(). Since we already visit LogicalApply.Children()[0],
                // correlated columns must have existed in columnStatsUsageCollector.colMap.
                for cor_col in &x.cor_cols {
                    self.add_predicate_column(&cor_col.column, false);
                }
            }
            LogicalKind::UnionAll => {
                let x = node
                    .as_any()
                    .downcast_ref::<LogicalUnionAll>()
                    .expect("LogicalUnionAll");
                self.collect_predicate_columns_for_union_all(ctx, x);
            }
            LogicalKind::CTE => {
                let x = node
                    .as_any()
                    .downcast_ref::<crate::logicalop::LogicalCTE>()
                    .expect("LogicalCTE");
                let (seed_lp, recur_lp, is_distinct) = {
                    let cte = x.cte.lock();
                    (
                        cte.seed_part_logical_plan,
                        cte.recursive_part_logical_plan,
                        cte.is_distinct,
                    )
                };
                // Visit SeedPartLogicalPlan and RecursivePartLogicalPlan first.
                self.collect_from_plan(ctx, &[], seed_lp, &[], &[]);
                if let Some(recur) = recur_lp {
                    self.collect_from_plan(ctx, &[], recur, &[], &[]);
                }
                // Schema change from seedPlan/recursivePlan to self.
                let columns = x.schema(&ctx.arena).columns.clone();
                let seed_columns = ctx.arena.get(seed_lp).schema(&ctx.arena).columns.clone();
                let recur_columns =
                    recur_lp.map(|r| ctx.arena.get(r).schema(&ctx.arena).columns.clone());
                let mut related_cols = Vec::with_capacity(2);
                for (i, col) in columns.iter().enumerate() {
                    related_cols.clear();
                    if let Some(sc) = seed_columns.get(i) {
                        related_cols.push(Arc::clone(sc));
                    }
                    if let Some(rc) = recur_columns.as_ref().and_then(|cols| cols.get(i)) {
                        related_cols.push(Arc::clone(rc));
                    }
                    self.update_col_map(col, &related_cols);
                }
                // If IsDistinct is true, then we use getColsNDV to calculate row count
                // (see (*LogicalCTE).DeriveStats). In this case statistics of all columns are needed.
                if is_distinct {
                    for col in &columns {
                        self.add_predicate_column(col, false);
                    }
                }
            }
            LogicalKind::CTETable => {
                let x = node
                    .as_any()
                    .downcast_ref::<crate::logicalop::LogicalCTETable>()
                    .expect("LogicalCTETable");
                // Schema change from seedPlan to self.
                for (i, col) in x.schema(&ctx.arena).columns.iter().enumerate() {
                    if let Some(sc) = x.seed_schema.columns.get(i) {
                        self.update_col_map(col, &[Arc::clone(sc)]);
                    }
                }
            }
            LogicalKind::Sort => {
                let x = node
                    .as_any()
                    .downcast_ref::<LogicalSort>()
                    .expect("LogicalSort");
                // Assume statistics of all the columns in ByItems are needed.
                for item in &x.by_items {
                    self.add_predicate_columns_from_expressions(
                        std::slice::from_ref(&item.expr),
                        false,
                    );
                }
            }
            LogicalKind::TopN => {
                let x = node
                    .as_any()
                    .downcast_ref::<LogicalTopN>()
                    .expect("LogicalTopN");
                // Assume statistics of all the columns in ByItems are needed.
                for item in &x.by_items {
                    self.add_predicate_columns_from_expressions(
                        std::slice::from_ref(&item.expr),
                        false,
                    );
                }
            }
            // Limit and TableDual have no arm; the others are not ported.
            _ => {}
        }
    }
}

// `collectPredicateColumnsForUnionAll` comes with set operations (D09.5).

/// The result of [`collect_column_stats_usage`]: the predicate columns (whether full
/// statistics are needed), the visited table ids and the partition ids of the tables.
pub type ColumnStatsUsage = (
    HashMap<TableItemKey, bool>,
    HashSet<i64>,
    HashMap<i64, Vec<i64>>,
);

/// CollectColumnStatsUsage collects column stats usage from logical plan, and sets the
/// interesting columns of every DataSource when the index pruning is enabled. With the plan
/// replayer capture on, the statistics of the visited tables go into `StmtCtx.TableStats`
/// (`recordTableRuntimeStats`).
// go: CollectColumnStatsUsage L1
pub fn collect_column_stats_usage(
    ctx: &mut PlanCtx<'_>,
    lp: PlanId,
) -> Result<ColumnStatsUsage, tidb_base::Error> {
    // Check if we need to collect index pruning columns
    let threshold = ctx.vars.opt_index_prune_threshold;
    let collect_index_pruning_cols = threshold >= 0;

    let mut collector = new_column_stats_usage_collector(
        ctx.vars.is_plan_replayer_capture_enabled(),
        collect_index_pruning_cols,
    );
    collector.collect_from_plan(ctx, &[], lp, &[], &[]);
    if let Some(visitedtbls) = collector.visitedtbls.take() {
        crate::core::rule_collect_plan_stats::record_table_runtime_stats(ctx, &visitedtbls)?;
    }

    // Populate DataSource field with the collected interesting columns (if index pruning is enabled)
    if let Some(m) = collector.interesting_cols_by_ds.take() {
        for (ds, cols) in m {
            if let Some(x) = ctx.arena.downcast_mut::<DataSource>(ds) {
                x.interesting_columns = cols;
            }
        }
    }

    Ok((
        collector.predicate_cols,
        collector.visited_phys_tbl_ids,
        collector.tbl_id2_partition_ids,
    ))
}
