//! go-file: pkg/planner/core/operator/logicalop/logical_show.go
//! go-file: pkg/planner/core/operator/logicalop/logical_show_ddl_jobs.go
//!
//! `LogicalShow` (`SHOW` statements, `specs/D12.12-show/spec.md`) and
//! `LogicalShowDDLJobs` (`ADMIN SHOW DDL JOBS`, D12.12 Slice 4).

use std::collections::HashMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_expression::{Column, Schema};
use tidb_parser::ast::ShowStmtType;
use tidb_parser::auth::{RoleIdentity, UserIdentity};
use tidb_parser::model::CIStr;

use crate::arena::PlanId;
use crate::base::LogicalPlan;
use crate::core::resolve::TableNameW;
use crate::core::show_predicate_extractor::ShowBaseExtractor;
use crate::logicalop::{BaseLogicalPlan, LogicalSchemaProducer, new_base_logical_plan};
use crate::planctx::PlanCtx;
use crate::property::StatsInfo;

/// Go 64-bit `size.SizeOfPointer`.
const SIZE_OF_POINTER: i64 = 8;
/// Go 64-bit `int64(unsafe.Sizeof(ShowContents{}))`.
const EMPTY_SHOW_CONTENTS_SIZE: i64 = 192;

/// ShowContents stores the contents for the `SHOW` statement.
#[derive(Clone, Debug, Default)]
pub struct ShowContents {
    /// Tp: Databases/Tables/Columns/....
    pub tp: ShowStmtType,
    /// DBName.
    pub db_name: String,
    /// Table: Used for showing columns.
    pub table: Option<TableNameW>,
    /// Partition: Use for showing partition.
    pub partition: CIStr,
    /// PartitionNames: `TableName.PartitionNames` for `SHOW TABLE ... PARTITION (...) REGIONS/DISTRIBUTIONS`.
    pub partition_names: Vec<CIStr>,
    /// Column: Used for `desc table column` (`Column.Name`).
    pub column: Option<CIStr>,
    /// IndexName.
    pub index_name: CIStr,
    /// ResourceGroupName: Used for showing resource group.
    pub resource_group_name: String,
    /// Flag: Some flag parsed from sql, such as FULL.
    pub flag: isize,
    /// User: Used for show grants.
    pub user: Option<UserIdentity>,
    /// Roles: Used for show grants.
    pub roles: Vec<RoleIdentity>,
    /// CountWarningsOrErrors: Used for showing count(*) warnings | errors.
    pub count_warnings_or_errors: bool,
    /// Full.
    pub full: bool,
    /// IfNotExists: Used for `show create database if not exists`.
    pub if_not_exists: bool,
    /// GlobalScope: Used by show variables.
    pub global_scope: bool,
    /// Extended: Used for `show extended columns from ...`.
    pub extended: bool,
    /// HasLimit: whether `ShowStmt.Limit != nil` (the limit operator itself is built by `PlanBuilder.buildLimit`).
    pub has_limit: bool,
    /// ImportJobID: Used for SHOW LOAD DATA JOB <jobID>.
    pub import_job_id: Option<i64>,
    /// DistributionJobID: Used for SHOW DISTRIBUTION JOB <JobID>.
    pub distribution_job_id: Option<i64>,
}

impl ShowContents {
    /// MemoryUsage return the memory usage of ShowContents
    // go: ShowContents.MemoryUsage L1
    pub fn memory_usage(&self) -> i64 {
        EMPTY_SHOW_CONTENTS_SIZE
            + self.db_name.len() as i64
            + self.partition.memory_usage()
            + self.index_name.memory_usage()
            + self.roles.capacity() as i64 * SIZE_OF_POINTER
    }
}

/// LogicalShow represents a show plan.
pub struct LogicalShow {
    /// The embedded `BaseLogicalPlan`.
    pub base: BaseLogicalPlan,
    /// The embedded `LogicalSchemaProducer`.
    pub sp: LogicalSchemaProducer,
    /// The embedded `ShowContents`.
    pub contents: ShowContents,
    /// Extractor.
    pub extractor: Option<Arc<ShowBaseExtractor>>,
}

impl LogicalShow {
    /// Init initializes LogicalShow.
    // go: LogicalShow.Init L1 [M-SELF]
    pub fn init(
        ctx: &PlanCtx<'_>,
        contents: ShowContents,
        extractor: Option<Arc<ShowBaseExtractor>>,
    ) -> LogicalShow {
        LogicalShow {
            base: new_base_logical_plan(ctx, tidb_observe::plancodec::id::TypeShow, 0),
            sp: LogicalSchemaProducer::new(None),
            contents,
            extractor,
        }
    }
}

impl LogicalPlan for LogicalShow {
    crate::logical_plan_boilerplate!(Show, producer);

    /// FindBestTask implements the base.LogicalPlan.<3rd> interface.
    // go: LogicalShow.FindBestTask L1
    fn find_best_task(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        _memo: &mut crate::logicalop::base_logical_plan::TaskMap,
        prop: &crate::property::PhysicalProperty,
        plan_counter: &mut tidb_sessionctx::planbase::PlanCounterTp,
        opt: &crate::util::optimizetrace::PhysicalOptimizeOp,
    ) -> Result<(crate::core::task_base::Task, i64), Error> {
        crate::core::find_best_task::find_best_task4_logical_show(
            self,
            ctx,
            prop,
            plan_counter,
            opt,
        )
    }

    /// DeriveStats implement base.LogicalPlan.<11th> interface.
    // go: LogicalShow.DeriveStats L1 [M-PLAN]
    fn derive_stats(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        _child_stats: &[Arc<StatsInfo>],
        _col_groups: &[Vec<Arc<Column>>],
    ) -> Result<Arc<StatsInfo>, Error> {
        if let Some(s) = self.base.plan.stats_info() {
            return Ok(Arc::clone(s));
        }
        // A fake count, just to avoid panic now.
        let stats = Arc::new(get_fake_stats(self.schema(&ctx.arena)));
        self.base.plan.set_stats(Some(Arc::clone(&stats)));
        Ok(stats)
    }
}

/// Fake 1-row stats for `LogicalShow` (`logical_show.go:146`).
// go: getFakeStats L1
pub fn get_fake_stats(schema: &Schema) -> StatsInfo {
    let mut col_ndvs = HashMap::with_capacity(schema.len());
    for col in &schema.columns {
        col_ndvs.insert(col.unique_id, 1.0);
    }
    StatsInfo {
        row_count: 1.0,
        col_ndvs,
        ..Default::default()
    }
}

/// LogicalShowDDLJobs is for showing DDL job list (`pkg/planner/core/operator/logicalop/logical_show_ddl_jobs.go:27`).
#[derive(Debug)]
pub struct LogicalShowDDLJobs {
    pub base: BaseLogicalPlan,
    pub sp: LogicalSchemaProducer,
    pub job_number: i64,
}

impl LogicalShowDDLJobs {
    /// Init initializes LogicalShowDDLJobs.
    // go: LogicalShowDDLJobs.Init L1 [M-SELF]
    pub fn init(ctx: &PlanCtx<'_>, job_number: i64) -> LogicalShowDDLJobs {
        LogicalShowDDLJobs {
            base: new_base_logical_plan(ctx, tidb_observe::plancodec::id::TypeShowDDLJobs, 0),
            sp: LogicalSchemaProducer::default(),
            job_number,
        }
    }
}

impl LogicalPlan for LogicalShowDDLJobs {
    crate::logical_plan_boilerplate!(ShowDDLJobs, producer);

    // go: LogicalShowDDLJobs.FindBestTask L1
    fn find_best_task(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        _memo: &mut crate::logicalop::base_logical_plan::TaskMap,
        prop: &crate::property::PhysicalProperty,
        plan_counter: &mut tidb_sessionctx::planbase::PlanCounterTp,
        opt: &crate::util::optimizetrace::PhysicalOptimizeOp,
    ) -> Result<(crate::core::task_base::Task, i64), Error> {
        crate::core::find_best_task::find_best_task4_logical_show_ddl_jobs(
            self,
            ctx,
            prop,
            plan_counter,
            opt,
        )
    }

    // go: LogicalShowDDLJobs.DeriveStats L1 [M-PLAN]
    fn derive_stats(
        &mut self,
        ctx: &mut PlanCtx<'_>,
        _this: PlanId,
        _child_stats: &[Arc<StatsInfo>],
        _col_groups: &[Vec<Arc<Column>>],
    ) -> Result<Arc<StatsInfo>, Error> {
        if let Some(s) = self.base.plan.stats_info() {
            return Ok(Arc::clone(s));
        }
        let stats = Arc::new(get_fake_stats(self.schema(&ctx.arena)));
        self.base.plan.set_stats(Some(Arc::clone(&stats)));
        Ok(stats)
    }
}
