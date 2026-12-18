//! go-file: pkg/executor/memtable_reader.go
//! go-file: pkg/executor/builder.go
//!
//! Generic `MemTableReaderExec` executor and `build_mem_table` dispatch (`D12.13`,
//! `specs/D12.13-infoschema-reader/spec.md` §2.2).
//!
//! Dispatches `STATEMENTS_SUMMARY*` tables to [`crate::stmtsummary`] (`D14.2`, zero regression)
//! and all 8 core `INFORMATION_SCHEMA` tables (`SCHEMATA`, `TABLES`, `COLUMNS`, `STATISTICS`,
//! `PARTITIONS`, `TIDB_INDEXES`, `KEY_COLUMN_USAGE`, `REFERENTIAL_CONSTRAINTS`) to
//! [`crate::infoschema_reader::MemTableRetriever`] / [`crate::infoschema_reader::HugeMemTableRetriever`].

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::mutrow::mut_row_from_types;
use tidb_execdetails::execdetails::RuntimeStats;
use tidb_infoschema::memtables::{
    TableCharacterSets, TableCheckConstraints, TableClientErrorsSummaryByHost,
    TableClientErrorsSummaryByUser, TableClientErrorsSummaryGlobal, TableClusterConfig,
    TableClusterHardware, TableClusterInfo, TableClusterLoad, TableClusterSystemInfo,
    TableCollationCharacterSetApplicability, TableCollations, TableColumnPrivileges, TableColumns,
    TableConstraints, TableDDLJobs, TableDataLockWaits, TableDeadlocks, TableEngines,
    TableKeyColumn, TableKeywords, TableMemoryUsage, TableMemoryUsageOpsHistory, TableMetricTables,
    TablePartitions, TablePlacementPolicies, TableProcesslist, TableProfiling, TableReferConst,
    TableRunawayWatches, TableSchemaPrivileges, TableSchemata, TableSequences, TableStatistics,
    TableTablePrivileges, TableTables, TableTiDBCheckConstraints, TableTiDBIndexes,
    TableTiDBServersInfo, TableTiDBTrx, TableTiFlashIndexes, TableTiFlashSegments,
    TableTiFlashTables, TableTrxSummary, TableUserAttributes, TableUserPrivileges,
    TableVariablesInfo, TableViews,
};
use tidb_memory::tracker::new_tracker;
use tidb_model::TableInfo;
use tidb_planner::PhysicalPlan;
use tidb_planner::core::memtable_predicate_extractor::TiFlashSystemTableExtractor;
use tidb_planner::core::physical_plans::PhysicalMemTable;
use tidb_sessionctx::variable::varsutil::tidb_opt_on;

use crate::exec::ExecCtx;
use crate::glue::SessionContext;
use crate::infoschema_reader::{
    DDLJobsReaderExec, DataLockWaitsTableRetriever, DeadlocksTableRetriever, HugeMemTableRetriever,
    MemTableRetriever, TiDBTrxTableRetriever, TiFlashSystemTableRetriever,
    build_runaway_watches_rows, build_servers_info_rows, build_user_attributes_rows,
    build_variables_info_rows,
};
use crate::internal::exec::executor::{
    self as exec, BaseExecutorV2, Executor, new_base_executor_v2,
};
use crate::show_ddl_jobs::DDLJobRetriever;
use crate::stmtsummary::{
    DummyRetriever, StmtSummaryRetriever, build_stmt_summary_retriever_from_plan,
    is_stmt_summary_table,
};

/// `dummyCloser` (`pkg/executor/memtable_reader.go:61-65`) embedded by retrievers that need
/// no close cleanup or custom runtime stats.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct DummyCloser;

impl DummyCloser {
    // go: dummyCloser.close L1
    pub(crate) fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }

    // go: dummyCloser.getRuntimeStats L1
    pub(crate) fn get_runtime_stats(&self) -> Option<Box<dyn RuntimeStats>> {
        None
    }
}

/// The retriever of a memory table (`memTableRetriever`).
pub(crate) enum Retriever {
    /// `dummyRetriever`: the `WHERE` clause is always false.
    Dummy(DummyRetriever),
    /// `stmtSummaryRetriever` (`D14.2`).
    StmtSummary(StmtSummaryRetriever),
    /// `memtableRetriever` (`D12.13`).
    MemTable(Box<MemTableRetriever>),
    /// `hugeMemTableRetriever` (`D12.13` `IS4`: `INFORMATION_SCHEMA.COLUMNS`).
    HugeMemTable(Box<HugeMemTableRetriever>),
    /// `tidbTrxTableRetriever` (`D12.13` `RL3`: `INFORMATION_SCHEMA.TIDB_TRX`).
    TiDBTrx(Box<TiDBTrxTableRetriever>),
    /// `deadlocksTableRetriever` (`D12.13` `RL4`: `INFORMATION_SCHEMA.DEADLOCKS`).
    Deadlocks(Box<DeadlocksTableRetriever>),
    /// `dataLockWaitsTableRetriever` (`D12.13` `CSD5`: `INFORMATION_SCHEMA.DATA_LOCK_WAITS`).
    DataLockWaits(Box<DataLockWaitsTableRetriever>),
    /// `TiFlashSystemTableRetriever` (`D12.13` `CSD5`: `INFORMATION_SCHEMA.TIFLASH_{TABLES,SEGMENTS,INDEXES}`).
    TiFlashSystemTable(Box<TiFlashSystemTableRetriever>),
    /// Test-only retriever double for verifying `MemTableReaderExec.Close` stats registration.
    #[cfg(test)]
    CustomStats {
        stats: Option<Box<dyn RuntimeStats>>,
        closed: Arc<std::sync::atomic::AtomicBool>,
        close_err: Option<String>,
    },
}

impl Retriever {
    // glue: memTableRetriever.close dispatch
    fn close(&mut self) -> Result<(), Error> {
        match self {
            Retriever::Dummy(_)
            | Retriever::StmtSummary(_)
            | Retriever::MemTable(_)
            | Retriever::HugeMemTable(_)
            | Retriever::TiDBTrx(_)
            | Retriever::Deadlocks(_)
            | Retriever::DataLockWaits(_)
            | Retriever::TiFlashSystemTable(_) => DummyCloser.close(),
            #[cfg(test)]
            Retriever::CustomStats {
                closed, close_err, ..
            } => {
                closed.store(true, std::sync::atomic::Ordering::SeqCst);
                match close_err.take() {
                    Some(msg) => Err(tidb_base::errors::new(msg)),
                    None => Ok(()),
                }
            }
        }
    }

    // glue: memTableRetriever.getRuntimeStats dispatch
    fn get_runtime_stats(&self) -> Option<Box<dyn RuntimeStats>> {
        match self {
            Retriever::Dummy(_)
            | Retriever::StmtSummary(_)
            | Retriever::MemTable(_)
            | Retriever::HugeMemTable(_)
            | Retriever::TiDBTrx(_)
            | Retriever::Deadlocks(_)
            | Retriever::DataLockWaits(_)
            | Retriever::TiFlashSystemTable(_) => DummyCloser.get_runtime_stats(),
            #[cfg(test)]
            Retriever::CustomStats { stats, .. } => stats.as_ref().map(|s| s.clone_stats()),
        }
    }
}

/// MemTableReaderExec executes memTable information retrieving from the MemTable components.
pub struct MemTableReaderExec {
    base: BaseExecutorV2,
    table: Arc<TableInfo>,
    retriever: Retriever,
    // cacheRetrieved: the inspection cache is for the cluster diagnostics tables only.
}

impl MemTableReaderExec {
    /// `MemTableReaderExec.isInspectionCacheableTable` (`pkg/executor/memtable_reader.go:83-94`).
    // go: MemTableReaderExec.isInspectionCacheableTable L1
    pub fn is_inspection_cacheable_table(&self, tbl_name: &str) -> bool {
        tbl_name == TableClusterConfig.to_ascii_lowercase()
            || tbl_name == TableClusterInfo.to_ascii_lowercase()
            || tbl_name == TableClusterSystemInfo.to_ascii_lowercase()
            || tbl_name == TableClusterLoad.to_ascii_lowercase()
            || tbl_name == TableClusterHardware.to_ascii_lowercase()
    }
}

/// Whether `table_name_o` is served by `MemTableRetriever` (`IS2` + `IS3` + `SM1`–`SM4` + `RL1`).
// glue: dispatch table check in executorBuilder.buildMemTable
fn is_ported_infoschema_table(table_name_o: &str) -> bool {
    matches!(
        table_name_o,
        TableSchemata
            | TableTables
            | TableStatistics
            | TablePartitions
            | TableTiDBIndexes
            | TableKeyColumn
            | TableReferConst
            | TableEngines
            | TableCharacterSets
            | TableCollations
            | TableCollationCharacterSetApplicability
            | TableProfiling
            | TableVariablesInfo
            | TableKeywords
            | TableViews
            | TableSequences
            | TableConstraints
            | TableCheckConstraints
            | TableTiDBCheckConstraints
            | TablePlacementPolicies
            | TableUserPrivileges
            | TableSchemaPrivileges
            | TableTablePrivileges
            | TableColumnPrivileges
            | TableUserAttributes
            | TableProcesslist
            | TableMemoryUsage
            | TableMemoryUsageOpsHistory
            | TableClientErrorsSummaryGlobal
            | TableClientErrorsSummaryByUser
            | TableClientErrorsSummaryByHost
            | TableTrxSummary
            | TableRunawayWatches
            | TableMetricTables
            | TableTiDBServersInfo
    )
}

/// `executorBuilder.buildMemTable` (`pkg/executor/builder.go`).
///
/// Lazy transaction activation (`sctx.activate_txn()`) and session context capture happen here,
/// before `Executor::open`, because `open(&mut self, _ctx: &ExecCtx)` does not hold the session
/// (N2).
// go: executorBuilder.buildMemTable L2 (statements_summary, core 8 IS tables, and SM1-SM4 static/meta/privilege tables implemented; remaining memory tables blocked-by:D12.13)
pub async fn build_mem_table(
    sctx: &mut dyn SessionContext,
    v: &PhysicalMemTable,
) -> Result<Box<dyn Executor>, Error> {
    let name_l = v.table.name.l.as_str();
    if is_stmt_summary_table(name_l) {
        let retriever = build_stmt_summary_retriever_from_plan(sctx, v)?;
        let vars = sctx.get_session_vars();
        return Ok(Box::new(MemTableReaderExec {
            base: new_base_executor_v2(
                vars,
                &sctx.sql_killer(),
                Some(v.schema().clone()),
                v.id() as isize,
                Vec::new(),
            ),
            table: Arc::clone(&v.table),
            retriever,
        }));
    }

    if is_ported_infoschema_table(&v.table.name.o) {
        // Align with Go MemTableReaderExec.Open (`memtable_reader.go:105-108`):
        // activate an already-valid lazy transaction so SELECT ... FROM INFORMATION_SCHEMA.*
        // holds a valid StartTS and blocks GC.
        if sctx.txn_valid_and_internal().0 {
            sctx.activate_txn().await?;
        }
        let is = sctx
            .get_txn_info_schema()
            .or_else(|| sctx.get_info_schema())
            .ok_or_else(|| tidb_base::errors::new("InfoSchema is not available"))?;
        let plan_ctx = sctx.get_plan_ctx();
        let precomputed_rows = if v.table.name.o.as_str() == TableVariablesInfo {
            Some(build_variables_info_rows(sctx.get_session_vars_mut()))
        } else if v.table.name.o.as_str() == TableUserAttributes {
            let raw_rows = sctx.fetch_user_attributes().await?;
            let vars = sctx.get_session_vars();
            Some(build_user_attributes_rows(
                raw_rows,
                vars.user.as_ref(),
                &vars.active_roles,
                plan_ctx.privilege_manager.as_deref(),
            ))
        } else if v.table.name.o.as_str() == TableRunawayWatches {
            let raw_rows = sctx.fetch_runaway_watches().await?;
            Some(build_runaway_watches_rows(raw_rows))
        } else if v.table.name.o.as_str() == TableTiDBServersInfo {
            let servers = sctx.fetch_all_server_info().await?;
            Some(build_servers_info_rows(servers))
        } else {
            None
        };
        let session_manager = sctx.session_manager();
        let memory_usage_snapshot = if v.table.name.o.as_str() == TableMemoryUsage {
            Some(sctx.memory_usage_snapshot())
        } else {
            None
        };
        let memory_usage_ops_history = if v.table.name.o.as_str() == TableMemoryUsageOpsHistory {
            Some(sctx.memory_usage_ops_history())
        } else {
            None
        };
        let vars = sctx.get_session_vars();
        let time_zone = vars
            .time_zone
            .as_ref()
            .map(Arc::clone)
            .unwrap_or_else(tidb_base::gostd::time::local);
        let stmt_time_zone = vars.stmt_ctx().time_zone();
        let (prof_val, prof_ok) = vars.get_system_var("profiling");
        let profiling_enabled = prof_ok && tidb_opt_on(&prof_val);
        let mem_tracker = new_tracker(v.id() as isize, -1);
        if let Some(parent) = &vars.stmt_ctx().mem_tracker {
            mem_tracker.attach_to(parent)?;
        }
        let retriever = Retriever::MemTable(Box::new(
            MemTableRetriever::new(
                Arc::clone(&v.table),
                v.columns.clone(),
                v.extractor.as_ref().map(|e| e.clone_box()),
                is,
                plan_ctx.privilege_manager,
                vars.active_roles.clone(),
                plan_ctx.stats_handle,
                time_zone,
                Some(mem_tracker),
                profiling_enabled,
                precomputed_rows,
            )
            .with_user(vars.user.clone())
            .with_runtime_local(
                session_manager,
                stmt_time_zone,
                memory_usage_snapshot,
                memory_usage_ops_history,
            ),
        ));
        return Ok(Box::new(MemTableReaderExec {
            base: new_base_executor_v2(
                vars,
                &sctx.sql_killer(),
                Some(v.schema().clone()),
                v.id() as isize,
                Vec::new(),
            ),
            table: Arc::clone(&v.table),
            retriever,
        }));
    }

    if v.table.name.o.as_str() == TableColumns {
        if sctx.txn_valid_and_internal().0 {
            sctx.activate_txn().await?;
        }
        let is = sctx
            .get_txn_info_schema()
            .or_else(|| sctx.get_info_schema())
            .ok_or_else(|| tidb_base::errors::new("InfoSchema is not available"))?;
        let view_is = sctx
            .get_domain_info_schema()
            .or_else(|| sctx.get_info_schema())
            .unwrap_or_else(|| Arc::clone(&is));
        let plan_ctx = sctx.get_plan_ctx();
        let expr_ctx = sctx.get_expr_ctx();
        let (active_roles, time_zone, parse_opts) = {
            let vars = sctx.get_session_vars();
            let tz = vars
                .time_zone
                .as_ref()
                .map(Arc::clone)
                .unwrap_or_else(tidb_base::gostd::time::local);
            (vars.active_roles.clone(), tz, vars.parse_options(false))
        };
        let retriever = Retriever::HugeMemTable(Box::new(
            HugeMemTableRetriever::build(
                Arc::clone(&v.table),
                v.columns.clone(),
                v.extractor.as_ref().map(|e| e.clone_box()),
                is,
                view_is,
                plan_ctx.privilege_manager,
                active_roles,
                expr_ctx,
                time_zone,
                parse_opts,
            )
            .await?,
        ));
        let vars = sctx.get_session_vars();
        return Ok(Box::new(MemTableReaderExec {
            base: new_base_executor_v2(
                vars,
                &sctx.sql_killer(),
                Some(v.schema().clone()),
                v.id() as isize,
                Vec::new(),
            ),
            table: Arc::clone(&v.table),
            retriever,
        }));
    }

    if v.table.name.o.as_str() == TableTiDBTrx {
        if sctx.txn_valid_and_internal().0 {
            sctx.activate_txn().await?;
        }
        let plan_ctx = sctx.get_plan_ctx();
        let session_manager = sctx.session_manager();
        let vars = sctx.get_session_vars();
        let retriever = Retriever::TiDBTrx(Box::new(TiDBTrxTableRetriever::new(
            v.columns.clone(),
            session_manager,
            plan_ctx.privilege_manager,
            vars.active_roles.clone(),
            vars.user.clone(),
        )));
        return Ok(Box::new(MemTableReaderExec {
            base: new_base_executor_v2(
                vars,
                &sctx.sql_killer(),
                Some(v.schema().clone()),
                v.id() as isize,
                Vec::new(),
            ),
            table: Arc::clone(&v.table),
            retriever,
        }));
    }

    if v.table.name.o.as_str() == TableDDLJobs {
        let is = sctx
            .get_txn_info_schema()
            .or_else(|| sctx.get_info_schema())
            .ok_or_else(|| tidb_base::errors::new("InfoSchema is not available"))?;
        let plan_ctx = sctx.get_plan_ctx();
        let store = sctx.get_store();
        let vars = sctx.get_session_vars();
        let time_zone = vars
            .time_zone
            .as_ref()
            .map(Arc::clone)
            .unwrap_or_else(tidb_base::gostd::time::local);
        let ddl_job_retriever =
            DDLJobRetriever::new(time_zone, v.extractor.as_ref().map(|e| e.clone_box()));
        return Ok(Box::new(DDLJobsReaderExec::new(
            new_base_executor_v2(
                vars,
                &sctx.sql_killer(),
                Some(v.schema().clone()),
                v.id() as isize,
                Vec::new(),
            ),
            ddl_job_retriever,
            is,
            store,
            plan_ctx.privilege_manager,
            vars.active_roles.clone(),
        )));
    }

    if v.table.name.o.as_str() == TableDeadlocks {
        let is = sctx
            .get_txn_info_schema()
            .or_else(|| sctx.get_info_schema())
            .ok_or_else(|| tidb_base::errors::new("InfoSchema is not available"))?;
        let plan_ctx = sctx.get_plan_ctx();
        let vars = sctx.get_session_vars();
        let has_process_priv = tidb_planner::core::logical_plan_builder::has_priv(
            plan_ctx.privilege_manager.as_deref(),
            &vars.active_roles,
            tidb_base::mysql::ProcessPriv,
        );
        let retriever = Retriever::Deadlocks(Box::new(DeadlocksTableRetriever::new(
            Arc::clone(&v.table),
            v.columns.clone(),
            is,
            has_process_priv,
        )));
        return Ok(Box::new(MemTableReaderExec {
            base: new_base_executor_v2(
                vars,
                &sctx.sql_killer(),
                Some(v.schema().clone()),
                v.id() as isize,
                Vec::new(),
            ),
            table: Arc::clone(&v.table),
            retriever,
        }));
    }

    if v.table.name.o.as_str() == TableDataLockWaits {
        let is = sctx
            .get_txn_info_schema()
            .or_else(|| sctx.get_info_schema())
            .ok_or_else(|| tidb_base::errors::new("InfoSchema is not available"))?;
        let domain_is = sctx.get_domain_info_schema();
        let store = sctx.get_store();
        let plan_ctx = sctx.get_plan_ctx();
        let vars = sctx.get_session_vars();
        let has_process_priv = tidb_planner::core::logical_plan_builder::has_priv(
            plan_ctx.privilege_manager.as_deref(),
            &vars.active_roles,
            tidb_base::mysql::ProcessPriv,
        );
        let retriever = Retriever::DataLockWaits(Box::new(DataLockWaitsTableRetriever::new(
            Arc::clone(&v.table),
            v.columns.clone(),
            is,
            domain_is,
            store,
            has_process_priv,
        )));
        return Ok(Box::new(MemTableReaderExec {
            base: new_base_executor_v2(
                vars,
                &sctx.sql_killer(),
                Some(v.schema().clone()),
                v.id() as isize,
                Vec::new(),
            ),
            table: Arc::clone(&v.table),
            retriever,
        }));
    }

    if matches!(
        v.table.name.o.as_str(),
        TableTiFlashTables | TableTiFlashSegments | TableTiFlashIndexes
    ) {
        let is = sctx
            .get_txn_info_schema()
            .or_else(|| sctx.get_info_schema())
            .ok_or_else(|| tidb_base::errors::new("InfoSchema is not available"))?;
        let store = sctx.get_store();
        let extractor = v
            .extractor
            .as_deref()
            .and_then(|e| e.as_any().downcast_ref::<TiFlashSystemTableExtractor>())
            .cloned()
            .unwrap_or_default();
        let vars = sctx.get_session_vars();
        let retriever = Retriever::TiFlashSystemTable(Box::new(TiFlashSystemTableRetriever::new(
            Arc::clone(&v.table),
            v.columns.clone(),
            is,
            store,
            extractor,
        )));
        return Ok(Box::new(MemTableReaderExec {
            base: new_base_executor_v2(
                vars,
                &sctx.sql_killer(),
                Some(v.schema().clone()),
                v.id() as isize,
                Vec::new(),
            ),
            table: Arc::clone(&v.table),
            retriever,
        }));
    }

    // glue: blocked-by:D12.13 (the retrievers of the other memory tables)
    Err(blocked("D12.13", "a memory table (buildMemTable)"))
}

#[async_trait]
impl Executor for MemTableReaderExec {
    // glue: M-SELF
    fn base(&self) -> &BaseExecutorV2 {
        &self.base
    }
    // glue: M-SELF
    fn base_mut(&mut self) -> &mut BaseExecutorV2 {
        &mut self.base
    }

    /// Open implements the Executor Open interface. Lazy transaction activation runs in
    /// [`build_mem_table`] because `open` does not hold the session (N2).
    // go: MemTableReaderExec.Open L2 (lazy txn activation runs in build_mem_table, N2)
    async fn open(&mut self, _ctx: &ExecCtx) -> Result<(), Error> {
        Ok(())
    }

    /// Next implements the Executor Next interface. The inspection cache is not consulted:
    /// it only holds the cluster diagnostics tables (`isInspectionCacheableTable`).
    // go: MemTableReaderExec.Next L2 (no inspection cache: not a cacheable table)
    async fn next(&mut self, ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        let _ = &self.table;
        let rows = match &mut self.retriever {
            Retriever::Dummy(r) => r.retrieve()?,
            Retriever::StmtSummary(r) => r.retrieve()?,
            Retriever::MemTable(r) => r.retrieve().await?,
            Retriever::HugeMemTable(r) => r.retrieve(ctx)?,
            Retriever::TiDBTrx(r) => r.retrieve()?,
            Retriever::Deadlocks(r) => r.retrieve().await?,
            Retriever::DataLockWaits(r) => r.retrieve().await?,
            Retriever::TiFlashSystemTable(r) => r.retrieve().await?,
            #[cfg(test)]
            Retriever::CustomStats { .. } => Vec::new(),
        };
        if rows.is_empty() {
            req.reset();
            return Ok(());
        }

        req.grow_and_reset(rows.len());
        let types: Vec<_> = exec::ret_types(self)
            .iter()
            .map(|t| t.as_ref().clone())
            .collect();
        let mut mutable_row = mut_row_from_types(&types);
        for row in &rows {
            mutable_row.set_datums(row);
            req.append_row(mutable_row.to_row());
        }
        Ok(())
    }

    /// Close implements the Executor Close interface (`pkg/executor/memtable_reader.go:157-162`).
    // go: MemTableReaderExec.Close L2 (registers retriever runtime stats via BaseExecutorV2 stmt_ctx before closing retriever, N2)
    async fn close(&mut self) -> Result<(), Error> {
        let stats = self.retriever.get_runtime_stats();
        let res = self.retriever.close();
        if let Some(stats) = stats
            && self.runtime_stats().is_some()
            && let Some(coll) = self
                .base
                .stats
                .stmt_ctx()
                .and_then(|sc| sc.runtime_stats_coll.as_ref())
        {
            coll.register_stats(self.base.meta.id() as i64, stats);
        }
        res
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use tidb_execdetails::execdetails::{
        ConcurrencyInfo, RuntimeStatsColl, RuntimeStatsWithConcurrencyInfo,
    };
    use tidb_memory::sqlkiller::SqlKiller;
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

    use super::*;

    struct DummyAcc;
    impl GlobalVarAccessor for DummyAcc {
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

    #[tokio::test]
    async fn dummy_closer_cacheable_tables_and_close_registers_runtime_stats() {
        let mut closer = DummyCloser;
        assert!(closer.close().is_ok());
        assert!(closer.get_runtime_stats().is_none());

        let mut vars = SessionVars::new(Box::new(DummyAcc));
        let coll = RuntimeStatsColl::new(None);
        vars.stmt_ctx_mut().runtime_stats_coll = Some(Arc::clone(&coll));
        let killer = Arc::new(SqlKiller::default());
        let closed = Arc::new(AtomicBool::new(false));
        let custom = RuntimeStatsWithConcurrencyInfo::default();
        custom.set_concurrency_info(&[ConcurrencyInfo::new("test_memtable", 3)]);

        let mut exec = MemTableReaderExec {
            base: new_base_executor_v2(&vars, &killer, None, 42, Vec::new()),
            table: Arc::new(TableInfo::default()),
            retriever: Retriever::CustomStats {
                stats: Some(Box::new(custom)),
                closed: Arc::clone(&closed),
                close_err: None,
            },
        };

        for cacheable in [
            "cluster_config",
            "cluster_info",
            "cluster_systeminfo",
            "cluster_load",
            "cluster_hardware",
        ] {
            assert!(
                exec.is_inspection_cacheable_table(cacheable),
                "{cacheable} must be inspection-cacheable"
            );
        }
        for non_cacheable in [
            "tables",
            "cluster_log",
            "metrics_tables",
            "tidb_servers_info",
        ] {
            assert!(
                !exec.is_inspection_cacheable_table(non_cacheable),
                "{non_cacheable} must not be inspection-cacheable"
            );
        }

        exec.close().await.unwrap();
        assert!(closed.load(Ordering::SeqCst));
        let registered = coll.get_root_stats(42).string();
        assert!(
            registered.contains("test_memtable:3"),
            "expected registered retriever stats in root stats, got: {registered}"
        );
    }
}
