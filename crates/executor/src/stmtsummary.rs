//! go-file: pkg/executor/stmtsummary.go
//!
//! The reader of `information_schema.STATEMENTS_SUMMARY` / `STATEMENTS_SUMMARY_HISTORY` /
//! `STATEMENTS_SUMMARY_EVICTED` and their `CLUSTER_*` counterparts (`MemTableReaderExec` with
//! the statements summary retriever, D14.2 spec §3.3 + D12.13 RL2 / CSD8c). Only the v1 retriever
//! is ported (`tidb_stmt_summary_enable_persistent` off); when persistent mode is enabled and the
//! request is not skipped (`SkipRequest`), `build_stmt_summary_retriever` returns
//! `blocked-by:D14.2` before `Open`.
//!
//! L2: Go's retriever reads the user, the PROCESS privilege and the time zone from the session
//! when it first reads; here they are taken when the executor is built (the same statement,
//! so the same values) because `Next` has no session.

use std::collections::BTreeSet;
use std::collections::HashSet;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::blocked::blocked;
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
use tidb_observe::stmtsummary::{
    StmtSummaryByDigestMap, new_stmt_summary_checker, new_stmt_summary_reader,
};
use tidb_planner::core::memtable_predicate_extractor::StatementsSummaryExtractor;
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

/// buildStmtSummaryRetriever. Checks `SkipRequest` first (matching Go L51-53); when persistent v2
/// (`StmtSummaryEnablePersistent`) is enabled on a non-skipped request, fails before `Open` with
/// `blocked-by:D14.2` (Rule 15).
// go: buildStmtSummaryRetriever L2 (the v2 retriever is blocked-by:D14.2; session values are taken here, module doc)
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
        return Err(stmt_summary_v2_blocked());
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

/// Persistent statements summary v2 (`tidb_stmt_summary_enable_persistent=ON`) is not ported yet.
// glue: blocked-by:D14.2 (persistent statements summary v2: stmtSummaryRetrieverV2)
fn stmt_summary_v2_blocked() -> Error {
    blocked(
        "D14.2",
        "persistent statements summary v2 (stmtSummaryRetrieverV2)",
    )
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
    };
    let retriever =
        build_stmt_summary_retriever(Arc::clone(&v.table), v.columns.clone(), extractor, session)?;
    if let Retriever::StmtSummary(r) = &retriever {
        r.check_boundaries()?;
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

    static TEST_GLOBAL_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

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
        }
    }

    #[test]
    fn evicted_retriever_privilege_projection_and_lifecycle() {
        let _guard = TEST_GLOBAL_LOCK.lock();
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
        StmtSummaryByDigestMap.clear();
        let _ = StmtSummaryByDigestMap.set_max_stmt_count(1);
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

        // Restore default capacity & clear.
        let _ = StmtSummaryByDigestMap.set_max_stmt_count(3000);
        StmtSummaryByDigestMap.clear();
    }

    #[test]
    fn persistent_v2_guard_covers_all_three_tables_and_respects_skip_request() {
        let _guard = TEST_GLOBAL_LOCK.lock();
        struct RestorePersistent(bool);
        impl Drop for RestorePersistent {
            fn drop(&mut self) {
                tidb_base::config::update_global(|c| {
                    c.instance.stmt_summary_enable_persistent = self.0;
                });
            }
        }
        let prev = tidb_base::config::get_global_config()
            .instance
            .stmt_summary_enable_persistent;
        let _restore = RestorePersistent(prev);
        tidb_base::config::update_global(|c| {
            c.instance.stmt_summary_enable_persistent = true;
        });

        // All 3 local tables must fail with blocked-by:D14.2 before Open when skip_request == false.
        for tbl_name in [
            TableStatementsSummary,
            TableStatementsSummaryHistory,
            TableStatementsSummaryEvicted,
        ] {
            let table = make_table_info(tbl_name, &["BEGIN_TIME"]);
            let cols = table.columns.as_ref().unwrap().clone();
            let err = match build_stmt_summary_retriever(table, cols, None, make_session(true)) {
                Err(e) => e,
                Ok(_) => panic!("expected blocked-by:D14.2 for {tbl_name}"),
            };
            assert!(
                err.to_string().contains("D14.2"),
                "expected D14.2 blocked error for {tbl_name}, got {err}"
            );
        }

        // SkipRequest MUST be checked BEFORE StmtSummaryEnablePersistent and yield DummyRetriever.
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
    }
}
