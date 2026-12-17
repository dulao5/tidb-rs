//! go-file: pkg/executor/stmtsummary.go
//! go-file: pkg/executor/memtable_reader.go
//!
//! The reader of `information_schema.STATEMENTS_SUMMARY` / `STATEMENTS_SUMMARY_HISTORY`
//! (`MemTableReaderExec` with the statements summary retriever, D14.2 spec §3.3). Only the
//! v1 retriever is ported (`tidb_stmt_summary_enable_persistent` off). The evicted table and
//! the cluster tables are boundaries.
//!
//! L2: Go's retriever reads the user, the PROCESS privilege and the time zone from the session
//! when it first reads; here they are taken when the executor is built (the same statement,
//! so the same values) because `Next` has no session.

use std::collections::BTreeSet;
use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_base::gostd::time::Location;
use tidb_chunk::chunk::Chunk;
use tidb_chunk::mutrow::mut_row_from_types;
use tidb_infoschema::cluster::{
    ClusterTableStatementsSummary, ClusterTableStatementsSummaryEvicted,
    ClusterTableStatementsSummaryHistory,
};
use tidb_infoschema::memtables::{
    TableStatementsSummary, TableStatementsSummaryEvicted, TableStatementsSummaryHistory,
};
use tidb_model::{ColumnInfo, TableInfo};
use tidb_observe::stmtsummary::{new_stmt_summary_checker, new_stmt_summary_reader};
use tidb_planner::PhysicalPlan;
use tidb_planner::core::memtable_predicate_extractor::StatementsSummaryExtractor;
use tidb_planner::core::physical_plans::PhysicalMemTable;
use tidb_types::datum::Datum;

use crate::exec::ExecCtx;
use crate::glue::SessionContext;
use crate::internal::exec::executor::{
    self as exec, BaseExecutorV2, Executor, new_base_executor_v2,
};

/// `defaultRetrieveCount`.
const DEFAULT_RETRIEVE_COUNT: usize = 1024;

/// The session values the retriever reads (see the module doc).
// glue: the session reads of initSummaryRowsReader, taken at build time
#[derive(Clone, Debug)]
pub struct RetrieverSession {
    /// `vars.User` (its user name; `None` is a nil user).
    pub user: Option<String>,
    /// `hasPriv(sctx, mysql.ProcessPriv)`.
    pub has_process_priv: bool,
    /// `vars.StmtCtx.TimeZone()`.
    pub tz: Arc<Location>,
}

/// hasPriv of the session (the planner's translation, with the session's privilege manager
/// and active roles).
// glue: call of hasPriv (tidb_planner::core::logical_plan_builder::has_priv)
fn has_priv(sctx: &dyn SessionContext, priv_: tidb_base::mysql::PrivilegeType) -> bool {
    let plan_ctx = sctx.get_plan_ctx();
    tidb_planner::core::logical_plan_builder::has_priv(
        plan_ctx.privilege_manager.as_deref(),
        &sctx.get_session_vars().active_roles,
        priv_,
    )
}

/// The retriever of a memory table (`memTableRetriever`).
enum Retriever {
    /// `dummyRetriever`: the `WHERE` clause is always false.
    Dummy,
    /// `stmtSummaryRetriever`.
    StmtSummary(StmtSummaryRetriever),
}

/// buildStmtSummaryRetriever. v2 (`StmtSummaryEnablePersistent`) is not ported: the
/// instance option is off by default and the new stack does not read it.
// go: buildStmtSummaryRetriever L2 (the v2 retriever is not ported; the session values are taken here, module doc)
fn build_stmt_summary_retriever(
    table: Arc<TableInfo>,
    columns: Vec<Arc<ColumnInfo>>,
    extractor: Option<&StatementsSummaryExtractor>,
    session: RetrieverSession,
) -> Retriever {
    let default_extractor = StatementsSummaryExtractor::default();
    let extractor = extractor.unwrap_or(&default_extractor);
    let mut digests = extractor.digests.as_ref().map(|set| {
        set.iter()
            .filter_map(|b| std::str::from_utf8(b).ok().map(str::to_owned))
            .collect::<BTreeSet<String>>()
    });
    if extractor.digests.as_ref().is_some_and(BTreeSet::is_empty) {
        digests = None;
    }
    if extractor.skip_request {
        return Retriever::Dummy;
    }
    Retriever::StmtSummary(StmtSummaryRetriever {
        table,
        columns,
        digests,
        session,
        rows_reader: None,
    })
}

/// stmtSummaryRetriever is used to retrieve statements summary.
struct StmtSummaryRetriever {
    table: Arc<TableInfo>,
    columns: Vec<Arc<ColumnInfo>>,
    digests: Option<BTreeSet<String>>,
    session: RetrieverSession,

    /// lazily initialized
    rows_reader: Option<RowsReader>,
}

impl StmtSummaryRetriever {
    // go: stmtSummaryRetriever.retrieve L1
    fn retrieve(&mut self) -> Result<Vec<Vec<Datum>>, Error> {
        self.ensure_rows_reader()?;
        Ok(self
            .rows_reader
            .as_mut()
            .expect("ensured")
            .read(DEFAULT_RETRIEVE_COUNT))
    }

    // go: stmtSummaryRetriever.ensureRowsReader L1
    fn ensure_rows_reader(&mut self) -> Result<(), Error> {
        if self.rows_reader.is_some() {
            return Ok(());
        }
        let reader = if is_evicted_table(&self.table.name.o) {
            return Err(evicted_table_blocked());
        } else {
            self.init_summary_rows_reader()?
        };
        self.rows_reader = Some(reader);
        Ok(())
    }

    /// Whether the reader can be created, checked when the executor is built: the evicted
    /// table, the cluster tables and uncollected columns stop at a boundary stub. Go creates
    /// the reader at the first `retrieve`; reporting `blocked` there, after Open, would leave
    /// the router unable to fall back, so the same checks run here first and `retrieve` then
    /// repeats them unchanged.
    // glue: the boundary checks of ensureRowsReader / initSummaryRowsReader / NewStmtSummaryReader, before Open (router fallback)
    fn check_boundaries(&self) -> Result<(), Error> {
        if is_evicted_table(&self.table.name.o) {
            return Err(evicted_table_blocked());
        }
        let columns: Vec<&str> = self.columns.iter().map(|c| c.name.o.as_str()).collect();
        let instance_addr = cluster_table_instance_addr(&self.table.name.o)?;
        new_stmt_summary_reader(
            self.session.user.clone(),
            self.session.has_process_priv,
            &columns,
            instance_addr,
            Arc::clone(&self.session.tz),
        )
        .map(drop)
    }

    // go: stmtSummaryRetriever.initSummaryRowsReader L2 (the session values are the build-time ones, module doc)
    fn init_summary_rows_reader(&self) -> Result<RowsReader, Error> {
        let columns: Vec<&str> = self.columns.iter().map(|c| c.name.o.as_str()).collect();
        let instance_addr = cluster_table_instance_addr(&self.table.name.o)?;
        let mut reader = new_stmt_summary_reader(
            self.session.user.clone(),
            self.session.has_process_priv,
            &columns,
            instance_addr,
            Arc::clone(&self.session.tz),
        )?;
        if let Some(digests) = &self.digests {
            // set checker to filter out statements not matching the given digests
            let digests: HashSet<String> = digests.iter().cloned().collect();
            reader.set_checker(Some(new_stmt_summary_checker(digests)));
        }
        let mut rows = Vec::new();
        if is_current_table(&self.table.name.o) {
            rows = reader.get_stmt_summary_current_rows()?;
        }
        if is_history_table(&self.table.name.o) {
            rows = reader.get_stmt_summary_history_rows()?;
        }
        Ok(new_simple_rows_reader(rows))
    }
}

/// rowsReader without a puller (the v1 reader only has the simple one).
struct RowsReader {
    rows: Vec<Vec<Datum>>,
}

// go: newSimpleRowsReader L1
fn new_simple_rows_reader(rows: Vec<Vec<Datum>>) -> RowsReader {
    RowsReader { rows }
}

impl RowsReader {
    /// `read`; `pull` has nothing to do without a puller.
    // go: rowsReader.read L2 (no puller)
    fn read(&mut self, max_count: usize) -> Vec<Vec<Datum>> {
        if max_count >= self.rows.len() {
            return std::mem::take(&mut self.rows);
        }
        let rest = self.rows.split_off(max_count);
        std::mem::replace(&mut self.rows, rest)
    }
}

/// The evicted statements summary table is not ported (initEvictedRowsReader).
// glue: stub of stmtSummaryRetriever.initEvictedRowsReader, blocked-by:D14.2 (STATEMENTS_SUMMARY_EVICTED: initEvictedRowsReader, ToEvictedCountDatum)
fn evicted_table_blocked() -> Error {
    blocked(
        "D14.2",
        "the evicted statements summary (initEvictedRowsReader)",
    )
}

// go: isClusterTable L1
fn is_cluster_table(original_table_name: &str) -> bool {
    [
        ClusterTableStatementsSummary,
        ClusterTableStatementsSummaryHistory,
        ClusterTableStatementsSummaryEvicted,
    ]
    .contains(&original_table_name)
}

// go: isCurrentTable L1
fn is_current_table(original_table_name: &str) -> bool {
    [TableStatementsSummary, ClusterTableStatementsSummary].contains(&original_table_name)
}

// go: isHistoryTable L1
fn is_history_table(original_table_name: &str) -> bool {
    [
        TableStatementsSummaryHistory,
        ClusterTableStatementsSummaryHistory,
    ]
    .contains(&original_table_name)
}

// go: isEvictedTable L1
fn is_evicted_table(original_table_name: &str) -> bool {
    [
        TableStatementsSummaryEvicted,
        ClusterTableStatementsSummaryEvicted,
    ]
    .contains(&original_table_name)
}

/// clusterTableInstanceAddr: the cluster tables need `infoschema.GetInstanceAddr`.
// go: clusterTableInstanceAddr L2 (GetInstanceAddr is a boundary)
fn cluster_table_instance_addr(original_table_name: &str) -> Result<String, Error> {
    if is_cluster_table(original_table_name) {
        // glue: blocked-by:D10.11 (the cluster statements summary tables: infoschema.GetInstanceAddr)
        return Err(blocked(
            "D10.11",
            "the cluster statements summary tables (GetInstanceAddr)",
        ));
    }
    Ok(String::new())
}

/// MemTableReaderExec executes memTable information retrieving from the MemTable components
pub struct MemTableReaderExec {
    base: BaseExecutorV2,
    table: Arc<TableInfo>,
    retriever: Retriever,
    // cacheRetrieved: the inspection cache is for the cluster diagnostics tables only.
}

/// The statements summary arm of `executorBuilder.buildMemTable`.
// go-part: executorBuilder.buildMemTable
pub fn build_stmt_summary_mem_table(
    sctx: &dyn SessionContext,
    v: &PhysicalMemTable,
) -> Result<Box<dyn Executor>, Error> {
    let name_l = v.table.name.l.as_str();
    let is_stmt_summary = [
        TableStatementsSummary,
        TableStatementsSummaryHistory,
        TableStatementsSummaryEvicted,
        ClusterTableStatementsSummary,
        ClusterTableStatementsSummaryHistory,
        ClusterTableStatementsSummaryEvicted,
    ]
    .iter()
    .any(|t| t.to_lowercase() == name_l);
    if !is_stmt_summary {
        // glue: blocked-by:D12.13 (the retrievers of the other memory tables)
        return Err(blocked("D12.13", "a memory table (buildMemTable)"));
    }
    let extractor = v
        .extractor
        .as_ref()
        .and_then(|e| e.as_any().downcast_ref::<StatementsSummaryExtractor>());
    let vars = sctx.get_session_vars();
    let session = RetrieverSession {
        user: vars.user.as_ref().map(|u| u.username.clone()),
        has_process_priv: has_priv(sctx, tidb_base::mysql::ProcessPriv),
        tz: vars.stmt_ctx().time_zone(),
    };
    let retriever =
        build_stmt_summary_retriever(Arc::clone(&v.table), v.columns.clone(), extractor, session);
    if let Retriever::StmtSummary(r) = &retriever {
        r.check_boundaries()?;
    }
    Ok(Box::new(MemTableReaderExec {
        base: new_base_executor_v2(
            vars,
            &sctx.sql_killer(),
            Some(v.schema().clone()),
            v.id() as isize,
            Vec::new(),
        ),
        table: Arc::clone(&v.table),
        retriever,
    }))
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

    /// Open implements the Executor Open interface. Go activates a transaction that is
    /// already valid (`Txn(false)` valid → `Txn(true)`), which returns it unchanged.
    // go: MemTableReaderExec.Open L2 (activating an already valid transaction changes nothing)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_reader_reads_in_batches() {
        let rows: Vec<Vec<Datum>> = (0..2500)
            .map(|i| vec![tidb_types::datum::new_int_datum(i)])
            .collect();
        let mut r = new_simple_rows_reader(rows);
        assert_eq!(r.read(DEFAULT_RETRIEVE_COUNT).len(), 1024);
        let second = r.read(DEFAULT_RETRIEVE_COUNT);
        assert_eq!(second.len(), 1024);
        assert_eq!(second[0][0].get_int64(), 1024);
        assert_eq!(r.read(DEFAULT_RETRIEVE_COUNT).len(), 452);
        assert!(r.read(DEFAULT_RETRIEVE_COUNT).is_empty());
    }

    #[test]
    fn table_kinds() {
        assert!(is_current_table("STATEMENTS_SUMMARY"));
        assert!(is_history_table("STATEMENTS_SUMMARY_HISTORY"));
        assert!(!is_current_table("STATEMENTS_SUMMARY_HISTORY"));
        assert!(is_cluster_table("CLUSTER_STATEMENTS_SUMMARY"));
        assert!(cluster_table_instance_addr("CLUSTER_STATEMENTS_SUMMARY").is_err());
        assert_eq!(
            cluster_table_instance_addr("STATEMENTS_SUMMARY").unwrap(),
            ""
        );
    }
}
