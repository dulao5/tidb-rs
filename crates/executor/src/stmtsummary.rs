//! go-file: pkg/executor/stmtsummary.go
//!
//! The reader of `information_schema.STATEMENTS_SUMMARY` / `STATEMENTS_SUMMARY_HISTORY` /
//! `STATEMENTS_SUMMARY_EVICTED` and their `CLUSTER_*` counterparts (`MemTableReaderExec` with
//! the statements summary v1 or persistent v2 retriever, D14.2 spec §3.3 + D12.13 RL2 / CSD8c +
//! D14.3 Part 2).
//!
//! L2: Go's retriever reads the user, the PROCESS privilege, DistSQLScanConcurrency, and the
//! time zone from the session when it first reads; here they are taken when the executor is
//! built (the same statement, so the same values) because `Next` has no session.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::dbterror::plannererrors::ErrSpecificAccessDenied;
use tidb_base::go_args;
use tidb_base::gostd::time::Location;
use tidb_execdetails::execdetails::RuntimeStats;
use tidb_infoschema::cluster::{
    ClusterTableStatementsSummary, ClusterTableStatementsSummaryEvicted,
    ClusterTableStatementsSummaryHistory, append_host_info_to_rows,
};
use tidb_infoschema::memtables::{
    TableStatementsSummary, TableStatementsSummaryEvicted, TableStatementsSummaryHistory,
};
use tidb_model::{ColumnInfo, TableInfo};
use tidb_observe::stmtsummary::v2::{
    self as stmtsummary_v2, StmtSummary as StmtSummaryV2,
    reader::{HistoryReader, StmtTimeRange, new_history_reader, new_mem_reader},
};
use tidb_observe::stmtsummary::{
    StmtSummaryByDigestMap, new_stmt_summary_checker, new_stmt_summary_reader,
};
use tidb_planner::core::memtable_predicate_extractor::{
    StatementsSummaryExtractor, StatementsSummaryTimeRange,
};
use tidb_planner::core::physical_plans::PhysicalMemTable;
use tidb_types::datum::Datum;

use crate::glue::SessionContext;
use crate::infoschema_reader::adjust_columns;
pub use crate::memtable_reader::MemTableReaderExec;
use crate::memtable_reader::Retriever;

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
    /// `infoschema.GetInstanceAddr(sctx)` captured at build time for `CLUSTER_*` tables.
    pub instance_addr: Option<String>,
    /// `vars.DistSQLScanConcurrency()` captured at build time for v2 `HistoryReader`.
    pub dist_sql_scan_concurrency: usize,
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

/// buildStmtSummaryRetriever. Checks `SkipRequest` first (matching Go L51-53); dispatches to
/// [`StmtSummaryRetrieverV2`] when `StmtSummaryEnablePersistent` is enabled, or v1
/// [`StmtSummaryRetriever`] otherwise.
// go: buildStmtSummaryRetriever L2 (session values are captured at build time, module doc)
fn build_stmt_summary_retriever(
    table: Arc<TableInfo>,
    columns: Vec<Arc<ColumnInfo>>,
    extractor: Option<&StatementsSummaryExtractor>,
    session: RetrieverSession,
) -> Result<Retriever, Error> {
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
        return Ok(Retriever::Dummy(DummyRetriever));
    }
    if tidb_base::config::get_global_config()
        .instance
        .stmt_summary_enable_persistent
    {
        let time_ranges = build_time_ranges(extractor.coarse_time_range.as_ref());
        return Ok(Retriever::StmtSummaryV2(Box::new(StmtSummaryRetrieverV2 {
            stmt_summary: stmtsummary_v2::global_stmt_summary(),
            table,
            columns,
            digests,
            time_ranges,
            session,
            rows_reader: None,
        })));
    }
    Ok(Retriever::StmtSummary(StmtSummaryRetriever {
        table,
        columns,
        digests,
        session,
        rows_reader: None,
    }))
}

/// dummyRetriever returns empty rows when predicates are statically unsatisfiable (`SkipRequest`).
pub(crate) struct DummyRetriever;

impl DummyRetriever {
    // go: dummyRetriever.retrieve L1
    pub(crate) fn retrieve(&mut self) -> Result<Vec<Vec<Datum>>, Error> {
        Ok(Vec::new())
    }
}

/// stmtSummaryRetriever is used to retrieve statements summary.
pub struct StmtSummaryRetriever {
    table: Arc<TableInfo>,
    columns: Vec<Arc<ColumnInfo>>,
    digests: Option<BTreeSet<String>>,
    session: RetrieverSession,

    /// lazily initialized
    rows_reader: Option<RowsReader>,
}

impl StmtSummaryRetriever {
    // go: stmtSummaryRetriever.retrieve L1
    pub fn retrieve(&mut self) -> Result<Vec<Vec<Datum>>, Error> {
        self.ensure_rows_reader()?;
        Ok(self
            .rows_reader
            .as_mut()
            .expect("ensured")
            .read(DEFAULT_RETRIEVE_COUNT))
    }

    // go: stmtSummaryRetriever.close L2 (v1 simpleRowsReader has no puller to close)
    pub fn close(&mut self) -> Result<(), Error> {
        self.rows_reader = None;
        Ok(())
    }

    // go: stmtSummaryRetriever.getRuntimeStats L1
    pub fn get_runtime_stats(&self) -> Option<Box<dyn RuntimeStats>> {
        None
    }

    // go: stmtSummaryRetriever.ensureRowsReader L1
    fn ensure_rows_reader(&mut self) -> Result<(), Error> {
        if self.rows_reader.is_some() {
            return Ok(());
        }
        let reader = if is_evicted_table(&self.table.name.o) {
            self.init_evicted_rows_reader()?
        } else {
            self.init_summary_rows_reader()?
        };
        self.rows_reader = Some(reader);
        Ok(())
    }

    /// Whether the reader can be created, checked when the executor is built: the cluster tables
    /// and uncollected columns stop at a boundary stub. Go creates the reader at the first
    /// `retrieve`; reporting `blocked` there, after Open, would leave the router unable to fall
    /// back, so the same checks run here first and `retrieve` then repeats them unchanged.
    /// Privilege checks (`1227`) for `STATEMENTS_SUMMARY_EVICTED` intentionally stay in
    /// `init_evicted_rows_reader` (execution time), matching Go (`EXPLAIN` / `LIMIT 0` succeed).
    // glue: the boundary checks of ensureRowsReader / initSummaryRowsReader / NewStmtSummaryReader, before Open (router fallback)
    fn check_boundaries(&self) -> Result<(), Error> {
        let instance_addr =
            cluster_table_instance_addr(&self.table.name.o, self.session.instance_addr.as_deref())?;
        if is_evicted_table(&self.table.name.o) {
            return Ok(());
        }
        let columns: Vec<&str> = self.columns.iter().map(|c| c.name.o.as_str()).collect();
        new_stmt_summary_reader(
            self.session.user.clone(),
            self.session.has_process_priv,
            &columns,
            instance_addr,
            Arc::clone(&self.session.tz),
        )
        .map(drop)
    }

    // go: stmtSummaryRetriever.initEvictedRowsReader L2 (session privilege and instance addr are taken at build time)
    fn init_evicted_rows_reader(&self) -> Result<RowsReader, Error> {
        check_privilege(self.session.has_process_priv)?;
        let mut rows = StmtSummaryByDigestMap.to_evicted_count_datum();
        if is_cluster_table(&self.table.name.o) {
            let instance_addr = cluster_table_instance_addr(
                &self.table.name.o,
                self.session.instance_addr.as_deref(),
            )?;
            rows = append_host_info_to_rows(&instance_addr, rows);
        }
        // rows are full-columned, so we need to adjust them to the required columns.
        Ok(new_simple_rows_reader(adjust_columns(
            &rows,
            &self.columns,
            &self.table,
        )))
    }

    // go: stmtSummaryRetriever.initSummaryRowsReader L2 (the session values are the build-time ones, module doc)
    fn init_summary_rows_reader(&self) -> Result<RowsReader, Error> {
        let columns: Vec<&str> = self.columns.iter().map(|c| c.name.o.as_str()).collect();
        let instance_addr =
            cluster_table_instance_addr(&self.table.name.o, self.session.instance_addr.as_deref())?;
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

/// stmtSummaryRetrieverV2 retrieves persistent statements summary v2 rows (memory window +
/// disk history files + evicted summary).
pub struct StmtSummaryRetrieverV2 {
    stmt_summary: Option<Arc<StmtSummaryV2>>,
    table: Arc<TableInfo>,
    columns: Vec<Arc<ColumnInfo>>,
    digests: Option<BTreeSet<String>>,
    time_ranges: Vec<StmtTimeRange>,
    session: RetrieverSession,

    /// lazily initialized
    rows_reader: Option<RowsReader>,
}

impl StmtSummaryRetrieverV2 {
    // go: stmtSummaryRetrieverV2.retrieve L2 (async read_async driving HistoryReader)
    pub async fn retrieve(&mut self) -> Result<Vec<Vec<Datum>>, Error> {
        self.ensure_rows_reader().await?;
        self.rows_reader
            .as_mut()
            .expect("ensured")
            .read_async(DEFAULT_RETRIEVE_COUNT)
            .await
    }

    // go: stmtSummaryRetrieverV2.close L2 (async close draining HistoryReader workers)
    pub async fn close_async(&mut self) -> Result<(), Error> {
        if let Some(mut reader) = self.rows_reader.take() {
            return reader.close_async().await;
        }
        Ok(())
    }

    // go: stmtSummaryRetrieverV2.getRuntimeStats L1
    pub fn get_runtime_stats(&self) -> Option<Box<dyn RuntimeStats>> {
        None
    }

    /// Pre-Open boundary check (matching [`StmtSummaryRetriever::check_boundaries`]): verifies
    /// `CLUSTER_*` instance address and validates column factories so uncollected N10 RU columns
    /// fail before `Open`.
    // glue: pre-Open boundary check for StmtSummaryRetrieverV2 (router fallback)
    fn check_boundaries(&self) -> Result<(), Error> {
        let _ =
            cluster_table_instance_addr(&self.table.name.o, self.session.instance_addr.as_deref())?;
        if is_evicted_table(&self.table.name.o) {
            return Ok(());
        }
        let columns: Vec<&str> = self.columns.iter().map(|c| c.name.o.as_str()).collect();
        stmtsummary_v2::column::make_column_factories(&columns).map(drop)
    }

    // go: stmtSummaryRetrieverV2.ensureRowsReader L2 (async init for HistoryReader discovery)
    async fn ensure_rows_reader(&mut self) -> Result<(), Error> {
        if self.rows_reader.is_some() {
            return Ok(());
        }
        let reader = if is_evicted_table(&self.table.name.o) {
            self.init_evicted_rows_reader()?
        } else {
            self.init_summary_rows_reader().await?
        };
        self.rows_reader = Some(reader);
        Ok(())
    }

    // go: stmtSummaryRetrieverV2.initEvictedRowsReader L2 (session privilege and instance addr captured at build time)
    fn init_evicted_rows_reader(&self) -> Result<RowsReader, Error> {
        check_privilege(self.session.has_process_priv)?;
        let mut rows = Vec::new();
        if let Some(row) = self.stmt_summary.as_ref().and_then(|s| s.evicted()) {
            rows.push(row);
        }
        if is_cluster_table(&self.table.name.o) {
            let instance_addr = cluster_table_instance_addr(
                &self.table.name.o,
                self.session.instance_addr.as_deref(),
            )?;
            rows = append_host_info_to_rows(&instance_addr, rows);
        }
        Ok(new_simple_rows_reader(adjust_columns(
            &rows,
            &self.columns,
            &self.table,
        )))
    }

    // go: stmtSummaryRetrieverV2.initSummaryRowsReader L2 (session values captured at build time; async HistoryReader)
    async fn init_summary_rows_reader(&self) -> Result<RowsReader, Error> {
        let columns: Vec<&str> = self.columns.iter().map(|c| c.name.o.as_str()).collect();
        let instance_addr =
            cluster_table_instance_addr(&self.table.name.o, self.session.instance_addr.as_deref())?;
        let digests: Option<HashSet<String>> = self
            .digests
            .as_ref()
            .map(|set| set.iter().cloned().collect());

        let mem = new_mem_reader(
            self.stmt_summary.clone(),
            &columns,
            instance_addr.clone(),
            Arc::clone(&self.session.tz),
            self.session.user.clone(),
            self.session.has_process_priv,
            digests.clone(),
            self.time_ranges.clone(),
        )?;
        let mem_rows = mem.rows();

        if is_history_table(&self.table.name.o) {
            let history = new_history_reader(
                &columns,
                instance_addr,
                Arc::clone(&self.session.tz),
                self.session.user.clone(),
                self.session.has_process_priv,
                digests,
                self.time_ranges.clone(),
                self.session.dist_sql_scan_concurrency,
            )
            .await?;
            return Ok(new_rows_reader(mem_rows, history));
        }

        Ok(new_simple_rows_reader(mem_rows))
    }
}

/// rowsReader batches pre-loaded memory rows followed by optional async puller batches
/// (`HistoryReader` for persistent v2 history tables).
struct RowsReader {
    puller: Option<HistoryReader>,
    rows: Vec<Vec<Datum>>,
}

// go: newSimpleRowsReader L1
fn new_simple_rows_reader(rows: Vec<Vec<Datum>>) -> RowsReader {
    RowsReader { puller: None, rows }
}

// go: newRowsReader L1
fn new_rows_reader(rows: Vec<Vec<Datum>>, puller: HistoryReader) -> RowsReader {
    RowsReader {
        puller: Some(puller),
        rows,
    }
}

impl RowsReader {
    /// Sync `read` for v1 `simpleRowsReader` (no puller).
    // go: rowsReader.read L2 (sync path for puller-less v1 reader; async v2 path uses read_async)
    fn read(&mut self, max_count: usize) -> Vec<Vec<Datum>> {
        if max_count >= self.rows.len() {
            return std::mem::take(&mut self.rows);
        }
        let rest = self.rows.split_off(max_count);
        std::mem::replace(&mut self.rows, rest)
    }

    /// Async `read` pulling batches from `HistoryReader` once in-memory rows are exhausted.
    // glue: async counterpart of rowsReader.read for StmtSummaryRetrieverV2
    async fn read_async(&mut self, max_count: usize) -> Result<Vec<Vec<Datum>>, Error> {
        self.pull_async().await?;
        Ok(self.read(max_count))
    }

    // go: rowsReader.pull L2 (async pull from HistoryReader; closes puller on EOF)
    async fn pull_async(&mut self) -> Result<(), Error> {
        if !self.rows.is_empty() {
            return Ok(());
        }
        let Some(puller) = self.puller.as_mut() else {
            return Ok(());
        };
        if let Some(rows) = puller.rows_async().await?
            && !rows.is_empty()
        {
            self.rows = rows;
            return Ok(());
        }
        if let Some(mut puller) = self.puller.take() {
            puller.close_async().await?;
        }
        Ok(())
    }

    // go: rowsReader.close L2 (async close of HistoryReader puller)
    async fn close_async(&mut self) -> Result<(), Error> {
        if let Some(mut puller) = self.puller.take() {
            return puller.close_async().await;
        }
        Ok(())
    }
}

/// checkPrivilege verifies PROCESS privilege for `STATEMENTS_SUMMARY_EVICTED`.
// go: checkPrivilege L2 (privilege is read from session at build time, module doc)
fn check_privilege(has_process_priv: bool) -> Result<(), Error> {
    if !has_process_priv {
        return Err(ErrSpecificAccessDenied.gen_with_stack_by_args(go_args!["PROCESS"]));
    }
    Ok(())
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

/// clusterTableInstanceAddr returns this TiDB instance's `IP:StatusPort` address for cluster
/// statements summary tables, or empty string for local statements summary tables.
// go: clusterTableInstanceAddr L2 (instance address captured from SessionContext::get_instance_addr at build time, N2)
fn cluster_table_instance_addr(
    original_table_name: &str,
    instance_addr: Option<&str>,
) -> Result<String, Error> {
    if is_cluster_table(original_table_name) {
        return instance_addr
            .map(str::to_owned)
            .ok_or_else(|| tidb_base::errors::new("info syncer is not initialized"));
    }
    Ok(String::new())
}

/// Converts planner coarse time range into v2 `StmtTimeRange` slice (`buildTimeRanges`).
// go: buildTimeRanges L1
fn build_time_ranges(tr: Option<&StatementsSummaryTimeRange>) -> Vec<StmtTimeRange> {
    let Some(tr) = tr else {
        return Vec::new();
    };
    vec![StmtTimeRange {
        begin: tr.start_time.unix(),
        end: tr.end_time.unix(),
    }]
}

/// Whether `name_l` (lowercased) is one of the statements summary tables.
// glue: table-name check for statements summary dispatch in build_mem_table
pub(crate) fn is_stmt_summary_table(name_l: &str) -> bool {
    [
        TableStatementsSummary,
        TableStatementsSummaryHistory,
        TableStatementsSummaryEvicted,
        ClusterTableStatementsSummary,
        ClusterTableStatementsSummaryHistory,
        ClusterTableStatementsSummaryEvicted,
    ]
    .iter()
    .any(|t| t.to_lowercase() == name_l)
}

/// Builds and boundary-checks the statements summary retriever for `build_mem_table`.
// glue: statements summary arm of executorBuilder.buildMemTable
pub(crate) fn build_stmt_summary_retriever_from_plan(
    sctx: &dyn SessionContext,
    v: &PhysicalMemTable,
) -> Result<Retriever, Error> {
    let extractor = v
        .extractor
        .as_ref()
        .and_then(|e| e.as_any().downcast_ref::<StatementsSummaryExtractor>());
    let instance_addr = if is_cluster_table(&v.table.name.o) {
        Some(sctx.get_instance_addr()?)
    } else {
        None
    };
    let vars = sctx.get_session_vars();
    let session = RetrieverSession {
        user: vars.user.as_ref().map(|u| u.username.clone()),
        has_process_priv: has_priv(sctx, tidb_base::mysql::ProcessPriv),
        tz: vars.stmt_ctx().time_zone(),
        instance_addr,
        dist_sql_scan_concurrency: vars.dist_sql_scan_concurrency().max(1) as usize,
    };
    let retriever =
        build_stmt_summary_retriever(Arc::clone(&v.table), v.columns.clone(), extractor, session)?;
    match &retriever {
        Retriever::StmtSummary(r) => r.check_boundaries()?,
        Retriever::StmtSummaryV2(r) => r.check_boundaries()?,
        _ => {}
    }
    Ok(retriever)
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
        assert!(cluster_table_instance_addr("CLUSTER_STATEMENTS_SUMMARY", None).is_err());
        assert_eq!(
            cluster_table_instance_addr("CLUSTER_STATEMENTS_SUMMARY", Some("127.0.0.1:10080"))
                .unwrap(),
            "127.0.0.1:10080"
        );
        assert_eq!(
            cluster_table_instance_addr("STATEMENTS_SUMMARY", None).unwrap(),
            ""
        );
    }

    fn make_table_info(name: &str, col_names: &[&str]) -> Arc<TableInfo> {
        let cols: Vec<Arc<ColumnInfo>> = col_names
            .iter()
            .enumerate()
            .map(|(i, n)| {
                Arc::new(ColumnInfo {
                    offset: i as isize,
                    name: tidb_parser::model::CIStr::new(n),
                    ..ColumnInfo::default()
                })
            })
            .collect();
        Arc::new(TableInfo {
            name: tidb_parser::model::CIStr::new(name),
            columns: Some(cols),
            ..TableInfo::default()
        })
    }

    struct TestLazyInfo(&'static str);

    impl tidb_observe::stmtsummary::StmtExecLazyInfo for TestLazyInfo {
        fn get_original_sql(&self) -> Result<String, Error> {
            Ok(self.0.to_string())
        }

        fn get_encoded_plan(&self) -> (String, String, Option<String>) {
            (String::new(), String::new(), None)
        }

        fn get_binary_plan(&self) -> Result<String, Error> {
            Ok(String::new())
        }

        fn get_plan_digest(&self) -> String {
            String::new()
        }
    }

    fn make_stmt_exec_info<'a>(
        schema: &str,
        digest: &str,
        sc: &'a tidb_sessionctx::stmtctx::StatementContext,
        lazy: &'a dyn tidb_observe::stmtsummary::StmtExecLazyInfo,
    ) -> tidb_observe::stmtsummary::StmtExecInfo<'a> {
        tidb_observe::stmtsummary::StmtExecInfo {
            schema_name: schema.to_string(),
            charset: "utf8mb4".to_string(),
            collation: "utf8mb4_bin".to_string(),
            normalized_sql: "select ?".to_string(),
            digest: digest.to_string(),
            prev_sql: String::new(),
            prev_sql_digest: String::new(),
            plan_digest: String::new(),
            user: "root".to_string(),
            total_latency: 1000,
            parse_latency: 100,
            compile_latency: 100,
            stmt_ctx: sc,
            cop_tasks: None,
            exec_detail: tidb_execdetails::execdetails::ExecDetails::default(),
            mem_max: 0,
            disk_max: 0,
            start_time: tidb_base::gostd::time::unix(1_700_000_000, 0),
            is_internal: false,
            succeed: true,
            plan_in_cache: false,
            plan_in_binding: false,
            exec_retry_count: 0,
            exec_retry_time: 0,
            stmt_exec_details: tidb_execdetails::execdetails::StmtExecDetails::default(),
            result_rows: 1,
            tikv_exec_details: tidb_execdetails::clientgo::ExecDetails::default(),
            cpu_usages: tidb_execdetails::ppcpuusage::CPUUsages::default(),
            prepared: false,
            resource_group_name: "default".to_string(),
            ru_details: None,
            plan_cache_unqualified: String::new(),
            lazy_info: lazy,
        }
    }

    fn make_session(has_process_priv: bool) -> RetrieverSession {
        RetrieverSession {
            user: Some("root".to_string()),
            has_process_priv,
            tz: tidb_base::gostd::time::utc(),
            instance_addr: Some("127.0.0.1:10080".to_string()),
            dist_sql_scan_concurrency: 4,
        }
    }

    #[test]
    fn evicted_retriever_privilege_projection_and_lifecycle() {
        let summary_guard = crate::testutil::StmtSummaryMapGuard::acquire_blocking();
        let table = make_table_info(
            TableStatementsSummaryEvicted,
            &["BEGIN_TIME", "END_TIME", "EVICTED_COUNT"],
        );
        let full_cols = table.columns.as_ref().unwrap().clone();

        // Without PROCESS privilege: build + check_boundaries succeed (EXPLAIN / LIMIT 0 parity),
        // while retrieve() fails with 1227.
        let mut r_nopriv = match build_stmt_summary_retriever(
            Arc::clone(&table),
            full_cols.clone(),
            None,
            make_session(false),
        )
        .unwrap()
        {
            Retriever::StmtSummary(r) => r,
            _ => panic!("expected StmtSummary"),
        };
        assert!(r_nopriv.check_boundaries().is_ok());
        let err = r_nopriv.retrieve().unwrap_err();
        assert!(
            err.to_string().contains("1227") && err.to_string().contains("PROCESS"),
            "expected 1227 PROCESS error, got {err}"
        );

        // Trigger an eviction in the global StmtSummaryByDigestMap and verify projection.
        let _ = summary_guard.set_max_stmt_count(1);
        let sc = tidb_sessionctx::stmtctx::new_stmt_ctx();
        let lazy1 = TestLazyInfo("select 1");
        let lazy2 = TestLazyInfo("select 2");
        let sei1 = make_stmt_exec_info("db_rl2_a", "digest_rl2_a", &sc, &lazy1);
        let sei2 = make_stmt_exec_info("db_rl2_b", "digest_rl2_b", &sc, &lazy2);
        StmtSummaryByDigestMap.add_statement(&sei1);
        StmtSummaryByDigestMap.add_statement(&sei2);

        // Projected & reordered columns: [EVICTED_COUNT, BEGIN_TIME]
        let projected_cols = vec![Arc::clone(&full_cols[2]), Arc::clone(&full_cols[0])];
        let mut r_priv = match build_stmt_summary_retriever(
            Arc::clone(&table),
            projected_cols,
            None,
            make_session(true),
        )
        .unwrap()
        {
            Retriever::StmtSummary(r) => r,
            _ => panic!("expected StmtSummary"),
        };
        assert!(r_priv.check_boundaries().is_ok());
        assert!(r_priv.get_runtime_stats().is_none());
        let rows = r_priv.retrieve().unwrap();
        assert!(!rows.is_empty(), "expected at least one evicted interval");
        assert_eq!(rows[0].len(), 2);
        assert!(rows[0][0].get_int64() >= 1);
        assert_eq!(
            rows[0][1].get_mysql_time().tp(),
            tidb_base::mysql::TypeTimestamp
        );
        // Second read exhausts the batch; close clears state cleanly.
        assert!(r_priv.retrieve().unwrap().is_empty());
        assert!(r_priv.close().is_ok());
    }

    #[test]
    fn persistent_v2_retriever_serves_current_history_evicted_and_boundaries() {
        struct TempDirGuard(std::path::PathBuf);
        impl Drop for TempDirGuard {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let tmp_dir = std::env::temp_dir().join(format!(
            "tidb-rs-stmtsummary-v2-test-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&tmp_dir).unwrap();
        let _tmp_guard = TempDirGuard(tmp_dir.clone());
        let log_path = tmp_dir.join("tidb-statements.log");
        let log_path_str = log_path.to_string_lossy().into_owned();
        let _cfg_guard = crate::testutil::GlobalConfigGuard::update_blocking(|c| {
            c.instance.stmt_summary_enable_persistent = true;
            c.instance.stmt_summary_filename = log_path_str.clone();
        });

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();

        struct CloseV2Guard;
        impl Drop for CloseV2Guard {
            fn drop(&mut self) {
                stmtsummary_v2::close();
            }
        }

        let ss_cfg = stmtsummary_v2::logger::StmtLogConfig {
            filename: log_path_str.clone(),
            file_max_size: 16,
            file_max_days: 3,
            file_max_backups: 0,
        };
        stmtsummary_v2::setup_on(rt.handle(), &ss_cfg).unwrap();
        let _v2_guard = CloseV2Guard;

        // Shrink max_stmt_count to 1 so the second statement triggers eviction.
        stmtsummary_v2::set_max_stmt_count(1).unwrap();
        let sc = tidb_sessionctx::stmtctx::new_stmt_ctx();
        let lazy1 = TestLazyInfo("select 101");
        let lazy2 = TestLazyInfo("select 202");
        let sei1 = make_stmt_exec_info("db_v2", "digest_v2_1", &sc, &lazy1);
        let sei2 = make_stmt_exec_info("db_v2", "digest_v2_2", &sc, &lazy2);
        stmtsummary_v2::add(&sei1);
        stmtsummary_v2::add(&sei2);

        // Pre-write a persisted history line on disk so HistoryReader merges memory + disk.
        std::fs::write(
            &log_path,
            "{\"begin\":1700000000,\"end\":1700001800,\"digest\":\"digest_v2_disk\",\"exec_count\":7,\"auth_users\":{\"root\":{}}}\n",
        )
        .unwrap();

        rt.block_on(async {
            // 1. SkipRequest MUST be checked BEFORE StmtSummaryEnablePersistent -> DummyRetriever.
            let skip_ext = StatementsSummaryExtractor {
                skip_request: true,
                ..StatementsSummaryExtractor::default()
            };
            for tbl_name in [TableStatementsSummary, TableStatementsSummaryHistory] {
                let table = make_table_info(tbl_name, &["DIGEST"]);
                let cols = table.columns.as_ref().unwrap().clone();
                let ret =
                    build_stmt_summary_retriever(table, cols, Some(&skip_ext), make_session(true))
                        .unwrap();
                match ret {
                    Retriever::Dummy(mut d) => assert!(d.retrieve().unwrap().is_empty()),
                    _ => panic!("expected DummyRetriever on skip_request for {tbl_name}"),
                }
            }

            // 2. N10 RU column fails before Open via check_boundaries.
            let n10_table = make_table_info(TableStatementsSummary, &["AVG_REQUEST_UNIT_READ"]);
            let n10_cols = n10_table.columns.as_ref().unwrap().clone();
            let n10_ret =
                build_stmt_summary_retriever(n10_table, n10_cols, None, make_session(true))
                    .unwrap();
            match n10_ret {
                Retriever::StmtSummaryV2(r) => {
                    let err = r.check_boundaries().unwrap_err();
                    assert!(err.to_string().contains("N10"), "got {err}");
                }
                _ => panic!("expected StmtSummaryV2"),
            }

            // 3. STATEMENTS_SUMMARY returns current window active + evicted rows (2 rows).
            let cur_table = make_table_info(TableStatementsSummary, &["DIGEST", "EXEC_COUNT"]);
            let cur_cols = cur_table.columns.as_ref().unwrap().clone();
            let mut cur_ret =
                match build_stmt_summary_retriever(cur_table, cur_cols, None, make_session(true))
                    .unwrap()
                {
                    Retriever::StmtSummaryV2(r) => r,
                    _ => panic!("expected StmtSummaryV2"),
                };
            assert!(cur_ret.check_boundaries().is_ok());
            assert!(cur_ret.get_runtime_stats().is_none());
            let cur_rows = cur_ret.retrieve().await.unwrap();
            assert_eq!(cur_rows.len(), 2);
            assert!(cur_ret.retrieve().await.unwrap().is_empty());
            cur_ret.close_async().await.unwrap();

            // 4. STATEMENTS_SUMMARY_HISTORY returns memory (2) + disk (1) = 3 rows.
            let hist_table =
                make_table_info(TableStatementsSummaryHistory, &["DIGEST", "EXEC_COUNT"]);
            let hist_cols = hist_table.columns.as_ref().unwrap().clone();
            let mut hist_ret =
                match build_stmt_summary_retriever(hist_table, hist_cols, None, make_session(true))
                    .unwrap()
                {
                    Retriever::StmtSummaryV2(r) => r,
                    _ => panic!("expected StmtSummaryV2"),
                };
            let mut all_hist = Vec::new();
            loop {
                let batch = hist_ret.retrieve().await.unwrap();
                if batch.is_empty() {
                    break;
                }
                all_hist.extend(batch);
            }
            hist_ret.close_async().await.unwrap();
            assert_eq!(all_hist.len(), 3);
            assert!(
                all_hist
                    .iter()
                    .any(|r| r[0].get_string() == b"digest_v2_disk" && r[1].get_int64() == 7)
            );

            // 5. STATEMENTS_SUMMARY_EVICTED checks PROCESS privilege at execution time and projects columns.
            let ev_table = make_table_info(
                ClusterTableStatementsSummaryEvicted,
                &["INSTANCE", "BEGIN_TIME", "END_TIME", "EVICTED_COUNT"],
            );
            let ev_cols = ev_table.columns.as_ref().unwrap().clone();
            let mut ev_no_priv = match build_stmt_summary_retriever(
                Arc::clone(&ev_table),
                ev_cols.clone(),
                None,
                make_session(false),
            )
            .unwrap()
            {
                Retriever::StmtSummaryV2(r) => r,
                _ => panic!("expected StmtSummaryV2"),
            };
            assert!(ev_no_priv.check_boundaries().is_ok());
            let err = ev_no_priv.retrieve().await.unwrap_err();
            assert!(err.to_string().contains("PROCESS"), "got {err}");

            let mut ev_priv = match build_stmt_summary_retriever(
                ev_table,
                vec![Arc::clone(&ev_cols[0]), Arc::clone(&ev_cols[3])],
                None,
                make_session(true),
            )
            .unwrap()
            {
                Retriever::StmtSummaryV2(r) => r,
                _ => panic!("expected StmtSummaryV2"),
            };
            let ev_rows = ev_priv.retrieve().await.unwrap();
            assert_eq!(ev_rows.len(), 1);
            assert_eq!(ev_rows[0][0].get_string(), b"127.0.0.1:10080");
            assert_eq!(ev_rows[0][1].get_int64(), 1);
            ev_priv.close_async().await.unwrap();

            // 6. build_time_ranges converts coarse time range accurately.
            assert!(build_time_ranges(None).is_empty());
            let tr = StatementsSummaryTimeRange {
                start_time: tidb_base::gostd::time::unix(100, 0),
                end_time: tidb_base::gostd::time::unix(200, 0),
            };
            assert_eq!(
                build_time_ranges(Some(&tr)),
                vec![StmtTimeRange {
                    begin: 100,
                    end: 200
                }]
            );
        });
    }
}
