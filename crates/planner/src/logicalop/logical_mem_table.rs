//! go-file: pkg/planner/core/operator/logicalop/logical_mem_table.go
//!
//! `LogicalMemTable`: a memory table of `INFORMATION_SCHEMA` (the statements summary tables
//! for now, D14.2 spec §3.3; the plan builder stops the others, D10.11). `QueryTimeRange`
//! (the `time_range` hint of the metrics and inspection tables) is not carried: those tables
//! stop in the plan builder.

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_expression::{Column, ExprRef, get_used_list};
use tidb_model::{ColumnInfo, TableInfo};
use tidb_parser::model::CIStr;

use crate::arena::PlanId;
use crate::base::LogicalPlan;
use crate::core::memtable_predicate_extractor::MemTablePredicateExtractor;
use crate::logicalop::{BaseLogicalPlan, LogicalSchemaProducer, new_base_logical_plan};
use crate::planctx::PlanCtx;
use crate::util::logicaltrace;
use crate::util::misc::QueryTimeRange;
use crate::util::optimizetrace::LogicalOptimizeOp;

/// LogicalMemTable represents a memory table or virtual table
/// Some memory tables wants to take the ownership of some predications
/// e.g
/// SELECT * FROM cluster_log WHERE type='tikv' AND address='192.16.5.32'
/// Assume that the table `cluster_log` is a memory table, which is used
/// to retrieve logs from remote components. In the above situation we should
/// send log search request to the target TiKV (192.16.5.32) directly instead of
/// requesting all cluster components log search gRPC interface to retrieve
/// log message and filtering them in TiDB node.
pub struct LogicalMemTable {
    /// The embedded `BaseLogicalPlan`.
    pub base: BaseLogicalPlan,
    /// The embedded `LogicalSchemaProducer`.
    pub sp: LogicalSchemaProducer,

    /// Extractor.
    pub extractor: Option<Box<dyn MemTablePredicateExtractor>>,
    /// DBName.
    pub db_name: CIStr,
    /// TableInfo.
    pub table_info: Arc<TableInfo>,
    /// Columns.
    pub columns: Vec<Arc<ColumnInfo>>,
    /// QueryTimeRange is used to specify the time range for metrics/inspection summary tables.
    pub query_time_range: QueryTimeRange,
}

impl LogicalMemTable {
    /// Init initializes LogicalMemTable.
    // go: LogicalMemTable.Init L1 [M-SELF]
    pub fn init(
        ctx: &PlanCtx<'_>,
        offset: isize,
        db_name: CIStr,
        table_info: Arc<TableInfo>,
        columns: Vec<Arc<ColumnInfo>>,
    ) -> LogicalMemTable {
        LogicalMemTable {
            base: new_base_logical_plan(ctx, tidb_observe::plancodec::id::TypeMemTableScan, offset),
            sp: LogicalSchemaProducer::new(None),
            extractor: None,
            db_name,
            table_info,
            columns,
            query_time_range: QueryTimeRange::default(),
        }
    }
}

impl LogicalPlan for LogicalMemTable {
    crate::logical_plan_boilerplate!(MemTable, producer);

    /// PredicatePushDown implements base.LogicalPlan.<1st> interface. The error is the
    /// boundary of an unported part of the extractor.
    // go: LogicalMemTable.PredicatePushDown L1
    fn predicate_push_down(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        mut predicates: Vec<ExprRef>,
        _opt: &LogicalOptimizeOp,
    ) -> Result<(Vec<ExprRef>, PlanId), Error> {
        if let Some(extractor) = self.extractor.as_mut() {
            // failpoint skipExtractor: not ported (test only).
            let schema = self.sp.schema(&[], &ctx.arena).clone_schema();
            let names = self.sp.output_names(&[], &ctx.arena).clone();
            predicates = extractor.extract(ctx, &schema, &names, predicates)?;
        }
        Ok((predicates, this))
    }

    /// PruneColumns implements base.LogicalPlan.<2nd> interface.
    // go: LogicalMemTable.PruneColumns L1
    fn prune_columns(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        this: PlanId,
        parent_used_cols: Vec<Arc<Column>>,
        opt: &LogicalOptimizeOp,
    ) -> Result<PlanId, Error> {
        use tidb_infoschema::cluster::{
            ClusterTableDeadlocks, ClusterTableSlowLog, ClusterTableStatementsSummary,
            ClusterTableStatementsSummaryHistory, ClusterTableTiDBTrx,
        };
        use tidb_infoschema::memtables::{
            TableDataLockWaits, TableDeadlocks, TableSlowQuery, TableStatementsSummary,
            TableStatementsSummaryHistory, TableTables, TableTiDBTrx,
        };
        let prunable = [
            TableStatementsSummary,
            TableStatementsSummaryHistory,
            TableSlowQuery,
            ClusterTableStatementsSummary,
            ClusterTableStatementsSummaryHistory,
            ClusterTableSlowLog,
            TableTiDBTrx,
            ClusterTableTiDBTrx,
            TableDataLockWaits,
            TableDeadlocks,
            ClusterTableDeadlocks,
            TableTables,
        ];
        if !prunable.contains(&self.table_info.name.o.as_str()) {
            return Ok(this);
        }
        let mut pruned_columns = Vec::new();
        let ectx = ctx.eval_ctx();
        let used = get_used_list(&*ectx, &parent_used_cols, self.schema(&ctx.arena));
        for i in (0..used.len()).rev() {
            if !used[i] && self.schema(&ctx.arena).len() > 1 {
                pruned_columns.push(Arc::clone(&self.schema(&ctx.arena).columns[i]));
                self.schema_mut(&mut ctx.arena).columns.remove(i);
                let mut names = self.sp.output_names(&[], &ctx.arena).clone();
                names.remove(i);
                self.sp.set_output_names(names);
                self.columns.remove(i);
            }
        }
        logicaltrace::append_column_prune_trace_step(self, ctx, &pruned_columns, opt);
        Ok(this)
    }

    /// FindBestTask implements the base.LogicalPlan.<3rd> interface.
    // go: LogicalMemTable.FindBestTask L1
    fn find_best_task(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        _memo: &mut crate::logicalop::base_logical_plan::TaskMap,
        prop: &crate::property::PhysicalProperty,
        plan_counter: &mut tidb_sessionctx::planbase::PlanCounterTp,
        opt: &crate::util::optimizetrace::PhysicalOptimizeOp,
    ) -> Result<(crate::core::task_base::Task, i64), Error> {
        crate::core::find_best_task::find_best_task4_logical_mem_table(
            self,
            ctx,
            prop,
            plan_counter,
            opt,
        )
    }

    /// DeriveStats implements base.LogicalPlan.<11th> interface.
    // go: LogicalMemTable.DeriveStats L1 [M-PLAN]
    fn derive_stats(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        _child_stats: &[Arc<crate::property::StatsInfo>],
        _col_groups: &[Vec<Arc<Column>>],
    ) -> Result<Arc<crate::property::StatsInfo>, Error> {
        if let Some(s) = self.base.plan.stats_info() {
            return Ok(Arc::clone(s));
        }
        let stats_table = tidb_statistics::table::pseudo_table(&self.table_info, false, false);
        let self_schema = self.schema(&ctx.arena);
        let realtime_count = stats_table.hist_coll.realtime_count;
        let mut stats = crate::property::StatsInfo {
            row_count: realtime_count as f64,
            col_ndvs: HashMap::with_capacity(
                self.table_info.columns.as_ref().map_or(0, |c| c.len()),
            ),
            hist_coll: Some(Arc::new(
                stats_table
                    .hist_coll
                    .generate_hist_coll_from_column_info(&self.table_info, &self_schema.columns)?,
            )),
            stats_version: tidb_statistics::table::PseudoVersion,
            ..Default::default()
        };
        for col in &self_schema.columns {
            stats.col_ndvs.insert(col.unique_id, realtime_count as f64);
        }
        let stats = Arc::new(stats);
        self.base.plan.set_stats(Some(Arc::clone(&stats)));
        Ok(stats)
    }
}
