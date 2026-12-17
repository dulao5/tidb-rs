//! go-file: pkg/executor/memtable_reader.go
//! go-file: pkg/executor/builder.go
//!
//! Generic `MemTableReaderExec` executor and `build_mem_table` dispatch (`D12.13`,
//! `specs/D12.13-infoschema-reader/spec.md` §2.2).
//!
//! Dispatches `STATEMENTS_SUMMARY*` tables to [`crate::stmtsummary`] (`D14.2`, zero regression)
//! and pure `InfoSchemaV2` tables (`SCHEMATA`, `STATISTICS`, `TIDB_INDEXES`, `KEY_COLUMN_USAGE`,
//! `REFERENTIAL_CONSTRAINTS`) to [`crate::infoschema_reader::MemTableRetriever`].

// Constants keep their Go names (mapping rule M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::mutrow::mut_row_from_types;
use tidb_infoschema::memtables::{
    TableKeyColumn, TablePartitions, TableReferConst, TableSchemata, TableStatistics, TableTables,
    TableTiDBIndexes,
};
use tidb_model::TableInfo;
use tidb_planner::PhysicalPlan;
use tidb_planner::core::physical_plans::PhysicalMemTable;

use crate::exec::ExecCtx;
use crate::glue::SessionContext;
use crate::infoschema_reader::MemTableRetriever;
use crate::internal::exec::executor::{
    self as exec, BaseExecutorV2, Executor, new_base_executor_v2,
};
use crate::stmtsummary::{
    StmtSummaryRetriever, build_stmt_summary_retriever_from_plan, is_stmt_summary_table,
};

/// The retriever of a memory table (`memTableRetriever`).
pub(crate) enum Retriever {
    /// `dummyRetriever`: the `WHERE` clause is always false.
    Dummy,
    /// `stmtSummaryRetriever` (`D14.2`).
    StmtSummary(StmtSummaryRetriever),
    /// `memtableRetriever` (`D12.13`).
    MemTable(MemTableRetriever),
}

/// MemTableReaderExec executes memTable information retrieving from the MemTable components.
pub struct MemTableReaderExec {
    base: BaseExecutorV2,
    table: Arc<TableInfo>,
    retriever: Retriever,
    // cacheRetrieved: the inspection cache is for the cluster diagnostics tables only.
}

/// Whether `table_name_o` is served by `MemTableRetriever` (`IS2` + `IS3`).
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
    )
}

/// `executorBuilder.buildMemTable` (`pkg/executor/builder.go`).
///
/// Lazy transaction activation (`sctx.activate_txn()`) and session context capture happen here,
/// before `Executor::open`, because `open(&mut self, _ctx: &ExecCtx)` does not hold the session
/// (N2).
// go-part: executorBuilder.buildMemTable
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
        let vars = sctx.get_session_vars();
        let time_zone = vars
            .time_zone
            .as_ref()
            .map(Arc::clone)
            .unwrap_or_else(tidb_base::gostd::time::local);
        let retriever = Retriever::MemTable(MemTableRetriever::new(
            Arc::clone(&v.table),
            v.columns.clone(),
            v.extractor.as_ref().map(|e| e.clone_box()),
            is,
            plan_ctx.privilege_manager,
            vars.active_roles.clone(),
            plan_ctx.stats_handle,
            time_zone,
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
    async fn next(&mut self, _ctx: &ExecCtx, req: &mut Chunk) -> Result<(), Error> {
        let _ = &self.table;
        let rows = match &mut self.retriever {
            Retriever::Dummy => Vec::new(),
            Retriever::StmtSummary(r) => r.retrieve()?,
            Retriever::MemTable(r) => r.retrieve().await?,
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
}
