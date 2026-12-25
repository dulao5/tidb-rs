//! go-file: pkg/infoschema/perfschema/tables.go
//!
//! Runtime row retrieval for `PERFORMANCE_SCHEMA` virtual tables (`perfSchemaTable.getRows`,
//! `perfSchemaTable.IterRecords`, `dataForRemoteProfile`, block `D06.6` Slice 2).
//!
//! Lives in `tidb-executor` (rank 14) rather than `tidb-infoschema` (rank 9) so `tidb-infoschema`
//! stays free of `tidb-store` / `tidb-domain` / HTTP cluster transport per `layers.toml`.

use std::sync::Arc;
use std::time::Duration;

use tidb_base::{Error, errors};
use tidb_infoschema::memtables::get_data_from_session_connect_attrs;
use tidb_infoschema::perfschema::tables::{
    tableNamePDProfileAllocs, tableNamePDProfileBlock, tableNamePDProfileCPU,
    tableNamePDProfileGoroutines, tableNamePDProfileMemory, tableNamePDProfileMutex,
    tableNameSessionAccountConnectAttrs, tableNameSessionConnectAttrs, tableNameSessionVariables,
    tableNameTiDBProfileAllocs, tableNameTiDBProfileBlock, tableNameTiDBProfileCPU,
    tableNameTiDBProfileGoroutines, tableNameTiDBProfileMemory, tableNameTiDBProfileMutex,
    tableNameTiKVProfileCPU,
};
use tidb_kv::kv::Storage;
use tidb_model::{ColumnInfo, TableInfo};
use tidb_parser::auth::UserIdentity;
use tidb_sessionctx::session_mgr::SessionManager;
use tidb_sessionctx::stmtctx::StatementContext;
use tidb_types::datum::{Datum, new_string_datum};

use crate::cluster_info::{
    INTERNAL_HTTP_TIMEOUT, get_etcd_members, get_pd_server_info, get_store_server_info,
};
use crate::profile::{CPU_PROFILE_INTERVAL, Collector, LocalCpuProfileFn, LocalHeapProfileFn};

const PD_PPROF_PROFILE: &str = "/pd/api/v1/debug/pprof/profile";
const PD_PPROF_HEAP: &str = "/pd/api/v1/debug/pprof/heap";
const PD_PPROF_MUTEX: &str = "/pd/api/v1/debug/pprof/mutex";
const PD_PPROF_ALLOCS: &str = "/pd/api/v1/debug/pprof/allocs";
const PD_PPROF_BLOCK: &str = "/pd/api/v1/debug/pprof/block";
const PD_PPROF_GOROUTINE_DEBUG2: &str = "/pd/api/v1/debug/pprof/goroutine?debug=2";

/// Fetches a pprof or goroutine profile from every TiKV or PD node in the cluster concurrently,
/// turning per-node failures and missing status addresses into statement warnings, sorting
/// results by status address ascending, and prepending the node address column
/// (`pkg/infoschema/perfschema/tables.go:307-423`).
// go: pkg/infoschema/perfschema/tables.go dataForRemoteProfile L2 (uses DiagStorage::http_get_node + futures::future::join_all, no failpoint hooks)
pub(crate) async fn data_for_remote_profile(
    store: Option<&dyn Storage>,
    stmt_ctx: Option<&StatementContext>,
    node_type: &str,
    uri: &str,
    is_goroutine: bool,
) -> Result<Vec<Vec<Datum>>, Error> {
    let diag = store
        .and_then(|s| s.diag_storage())
        .ok_or_else(|| errors::new("storage is not an etcd/TiKV backend"))?;

    let servers = match node_type {
        "tikv" => get_store_server_info(diag).await?,
        "pd" => {
            let members = get_etcd_members(store).await?;
            get_pd_server_info(diag, &members, stmt_ctx).await?
        }
        other => {
            return Err(errors::new(format!(
                "{other} does not support profile remote component"
            )));
        }
    };

    let mut active_addrs = Vec::with_capacity(servers.len());
    for server in servers {
        if server.status_addr.is_empty() {
            let warn = tidb_base::errors::new_no_stack_error(format!(
                "TiKV node {} does not contain status address",
                server.address
            ));
            if let Some(sc) = stmt_ctx {
                sc.append_warning(warn);
            }
            continue;
        }
        active_addrs.push(server.status_addr);
    }

    let headers = [
        ("PD-Allow-follower-handle", "true"),
        ("Content-Type", "application/protobuf"),
    ];
    let mut futs = Vec::with_capacity(active_addrs.len());
    for status_addr in active_addrs {
        futs.push(async move {
            let url = format!("http://{status_addr}{uri}");
            let resp = match diag
                .http_get_node(&status_addr, uri, &headers, None, INTERNAL_HTTP_TIMEOUT)
                .await
            {
                Ok(r) => r,
                Err(err) => return (status_addr, Err(err)),
            };
            if resp.status != 200 {
                return (
                    status_addr,
                    Err(errors::new(format!(
                        "request {url} failed: {}",
                        resp.status_text()
                    ))),
                );
            }
            let collector = Collector::default();
            let rows = if is_goroutine {
                collector.parse_goroutines(&resp.body)
            } else {
                collector.profile_reader_to_datums(&resp.body)
            };
            (status_addr, rows)
        });
    }

    let raw_results = futures::future::join_all(futs).await;
    let mut ok_results: Vec<(String, Vec<Vec<Datum>>)> = Vec::with_capacity(raw_results.len());
    for (addr, res) in raw_results {
        match res {
            Ok(rows) => ok_results.push((addr, rows)),
            Err(err) => {
                if let Some(sc) = stmt_ctx {
                    sc.append_warning(err);
                }
            }
        }
    }
    ok_results.sort_by(|a, b| a.0.cmp(&b.0));

    let mut final_rows = Vec::new();
    for (addr, rows) in ok_results {
        let addr_datum = new_string_datum(addr);
        for row in rows {
            let mut full = Vec::with_capacity(row.len() + 1);
            full.push(addr_datum.clone());
            full.extend(row);
            final_rows.push(full);
        }
    }
    Ok(final_rows)
}

/// `MemTableReaderExec` retriever backing all 33 `PERFORMANCE_SCHEMA` virtual tables.
pub(crate) struct PerfSchemaRetriever {
    table: Arc<TableInfo>,
    columns: Vec<Arc<ColumnInfo>>,
    store: Option<Arc<dyn Storage>>,
    session_manager: Option<Arc<dyn SessionManager>>,
    user: Option<UserIdentity>,
    precomputed_session_vars: Option<Vec<Vec<Datum>>>,
    local_cpu_profiler: Option<LocalCpuProfileFn>,
    local_heap_profiler: Option<LocalHeapProfileFn>,
    cpu_profile_interval: Option<Duration>,
    retrieved: bool,
}

impl PerfSchemaRetriever {
    #[expect(
        clippy::too_many_arguments,
        reason = "N2 capture of build_mem_table session inputs for PERFORMANCE_SCHEMA tables"
    )]
    // glue: constructor capturing session state in build_mem_table (N2)
    pub(crate) fn new(
        table: Arc<TableInfo>,
        columns: Vec<Arc<ColumnInfo>>,
        store: Option<Arc<dyn Storage>>,
        session_manager: Option<Arc<dyn SessionManager>>,
        user: Option<UserIdentity>,
        precomputed_session_vars: Option<Vec<Vec<Datum>>>,
        local_cpu_profiler: Option<LocalCpuProfileFn>,
        local_heap_profiler: Option<LocalHeapProfileFn>,
    ) -> Self {
        Self {
            table,
            columns,
            store,
            session_manager,
            user,
            precomputed_session_vars,
            local_cpu_profiler,
            local_heap_profiler,
            cpu_profile_interval: None,
            retrieved: false,
        }
    }

    /// `perfSchemaTable.getRows` (`pkg/infoschema/perfschema/tables.go:236-287`).
    // go: pkg/infoschema/perfschema/tables.go perfSchemaTable.getRows L2 (session vars precomputed in build_mem_table, N2; local cpu/heap via callbacks; 4 Go-only tidb_profile_* return R11 error)
    pub(crate) async fn get_rows(
        &mut self,
        stmt_ctx: Option<&StatementContext>,
    ) -> Result<Vec<Vec<Datum>>, Error> {
        let interval = self.cpu_profile_interval.unwrap_or(CPU_PROFILE_INTERVAL);
        let interval_secs = interval.as_secs();
        let collector = Collector {
            cpu_profile_interval: Some(interval),
            local_cpu_profiler: self.local_cpu_profiler.as_ref().map(Arc::clone),
            local_heap_profiler: self.local_heap_profiler.as_ref().map(Arc::clone),
        };
        let store_ref = self.store.as_deref();

        #[allow(non_upper_case_globals)]
        let full_rows = match self.table.name.l.as_str() {
            tableNameTiDBProfileCPU => collector.profile_graph("cpu").await?,
            tableNameTiDBProfileMemory => collector.profile_graph("heap").await?,
            tableNameTiDBProfileMutex => collector.profile_graph("mutex").await?,
            tableNameTiDBProfileAllocs => collector.profile_graph("allocs").await?,
            tableNameTiDBProfileBlock => collector.profile_graph("block").await?,
            tableNameTiDBProfileGoroutines => collector.profile_graph("goroutine").await?,
            tableNameTiKVProfileCPU => {
                let uri = format!("/debug/pprof/profile?seconds={interval_secs}");
                data_for_remote_profile(store_ref, stmt_ctx, "tikv", &uri, false).await?
            }
            tableNamePDProfileCPU => {
                let uri = format!("{PD_PPROF_PROFILE}?seconds={interval_secs}");
                data_for_remote_profile(store_ref, stmt_ctx, "pd", &uri, false).await?
            }
            tableNamePDProfileMemory => {
                data_for_remote_profile(store_ref, stmt_ctx, "pd", PD_PPROF_HEAP, false).await?
            }
            tableNamePDProfileMutex => {
                data_for_remote_profile(store_ref, stmt_ctx, "pd", PD_PPROF_MUTEX, false).await?
            }
            tableNamePDProfileAllocs => {
                data_for_remote_profile(store_ref, stmt_ctx, "pd", PD_PPROF_ALLOCS, false).await?
            }
            tableNamePDProfileBlock => {
                data_for_remote_profile(store_ref, stmt_ctx, "pd", PD_PPROF_BLOCK, false).await?
            }
            tableNamePDProfileGoroutines => {
                data_for_remote_profile(store_ref, stmt_ctx, "pd", PD_PPROF_GOROUTINE_DEBUG2, true)
                    .await?
            }
            tableNameSessionVariables => self.precomputed_session_vars.take().unwrap_or_default(),
            tableNameSessionConnectAttrs => get_data_from_session_connect_attrs(
                self.session_manager.as_deref(),
                self.user.as_ref(),
                false,
            )?,
            tableNameSessionAccountConnectAttrs => get_data_from_session_connect_attrs(
                self.session_manager.as_deref(),
                self.user.as_ref(),
                true,
            )?,
            _ => Vec::new(),
        };

        let table_col_count = self.table.columns.as_ref().map_or(0, Vec::len);
        if self.columns.len() == table_col_count
            && self
                .columns
                .iter()
                .enumerate()
                .all(|(i, c)| c.offset as usize == i)
        {
            return Ok(full_rows);
        }
        let mut projected = Vec::with_capacity(full_rows.len());
        for full_row in full_rows {
            let mut row = Vec::with_capacity(self.columns.len());
            for col in &self.columns {
                let idx = col.offset as usize;
                row.push(full_row.get(idx).cloned().unwrap_or_default());
            }
            projected.push(row);
        }
        Ok(projected)
    }

    /// `perfSchemaTable.IterRecords` (`pkg/infoschema/perfschema/tables.go:290-305`).
    // go: pkg/infoschema/perfschema/tables.go perfSchemaTable.IterRecords L2 (async method on PerfSchemaRetriever over captured N2 session inputs)
    pub(crate) async fn iter_records<F>(
        &mut self,
        stmt_ctx: Option<&StatementContext>,
        mut f: F,
    ) -> Result<(), Error>
    where
        F: FnMut(i64, Vec<Datum>) -> Result<bool, Error>,
    {
        let rows = self.get_rows(stmt_ctx).await?;
        for (i, row) in rows.into_iter().enumerate() {
            if !f(i as i64, row)? {
                break;
            }
        }
        Ok(())
    }

    // glue: MemTableReaderExec retriever entry point delegating to iter_records
    pub(crate) async fn retrieve(
        &mut self,
        stmt_ctx: Option<&StatementContext>,
    ) -> Result<Vec<Vec<Datum>>, Error> {
        if self.retrieved {
            return Ok(Vec::new());
        }
        self.retrieved = true;
        let mut out = Vec::new();
        self.iter_records(stmt_ctx, |_handle, row| {
            out.push(row);
            Ok(true)
        })
        .await?;
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Mutex;

    use tidb_kv::diag::{
        DiagHttpResponse, DiagLockWaitEntry, DiagLogStream, DiagPdMembers, DiagRegionInfo,
        DiagResourceGroup, DiagSearchLogRequest, DiagServerInfoItem, DiagStorage, DiagStoreMeta,
    };
    use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
    use tidb_kv::version::Version;

    use super::*;
    use crate::profile::testutil::encode_sample_pprof;

    type RecordedRequest = (String, String, Vec<(String, String)>);

    struct ProfileMockStore {
        pd_urls: Vec<String>,
        stores: Vec<DiagStoreMeta>,
        responses: HashMap<(String, String), Result<DiagHttpResponse, String>>,
        seen_headers: Mutex<Vec<RecordedRequest>>,
    }

    impl DiagStorage for ProfileMockStore {
        fn get_all_stores(&self, _exclude_tombstone: bool) -> KvFuture<'_, Vec<DiagStoreMeta>> {
            let out = self.stores.clone();
            Box::pin(async move { Ok(out) })
        }
        fn get_cached_tikv_stores(&self) -> KvFuture<'_, Vec<DiagStoreMeta>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn get_store(&self, _: u64) -> KvFuture<'_, DiagStoreMeta> {
            Box::pin(async { Err(errors::new("unused")) })
        }
        fn get_region_by_id(&self, _: u64) -> KvFuture<'_, Option<DiagRegionInfo>> {
            Box::pin(async { Ok(None) })
        }
        fn get_members(&self) -> KvFuture<'_, DiagPdMembers> {
            Box::pin(async { Ok(DiagPdMembers::default()) })
        }
        fn pd_http_urls(&self) -> KvFuture<'_, Vec<String>> {
            let out = self.pd_urls.clone();
            Box::pin(async move { Ok(out) })
        }
        fn pd_http_get<'a>(
            &'a self,
            _: &'a str,
            _: &'a [(&'a str, &'a str)],
            _: Option<&'a [u8]>,
            _: Duration,
        ) -> KvFuture<'a, DiagHttpResponse> {
            Box::pin(async { Err(errors::new("unused")) })
        }
        fn http_get_node<'a>(
            &'a self,
            addr: &'a str,
            path: &'a str,
            headers: &'a [(&'a str, &'a str)],
            _body: Option<&'a [u8]>,
            _timeout: Duration,
        ) -> KvFuture<'a, DiagHttpResponse> {
            self.seen_headers.lock().unwrap().push((
                addr.to_owned(),
                path.to_owned(),
                headers
                    .iter()
                    .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                    .collect(),
            ));
            let res = self
                .responses
                .get(&(addr.to_owned(), path.to_owned()))
                .cloned()
                .unwrap_or_else(|| Err(format!("unexpected {addr}{path}")));
            Box::pin(async move { res.map_err(errors::new) })
        }
        fn list_resource_groups(&self) -> KvFuture<'_, Vec<DiagResourceGroup>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn get_lock_wait_info<'a>(
            &'a self,
            _: &'a str,
            _: Duration,
        ) -> KvFuture<'a, Vec<DiagLockWaitEntry>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn get_ti_flash_system_table<'a>(
            &'a self,
            _: &'a str,
            _: &'a str,
            _: Duration,
        ) -> KvFuture<'a, Vec<u8>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn fetch_server_info<'a>(
            &'a self,
            _: &'a str,
            _: i32,
            _: Duration,
        ) -> KvFuture<'a, Vec<DiagServerInfoItem>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn search_log<'a>(
            &'a self,
            _: &'a str,
            _: DiagSearchLogRequest,
        ) -> KvFuture<'a, DiagLogStream> {
            Box::pin(async { Err(errors::new("unused")) })
        }
    }

    impl Storage for ProfileMockStore {
        fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            Box::pin(async { Err(errors::new("unused")) })
        }
        fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
            unreachable!()
        }
        fn get_client(&self) -> Arc<dyn Client> {
            unreachable!()
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "profile-mock".to_owned()
        }
        fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
            Box::pin(async { Ok(Version { ver: 1 }) })
        }
        fn name(&self) -> String {
            "profile-mock".to_owned()
        }
        fn describe(&self) -> String {
            "profile-mock".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
        fn diag_storage(&self) -> Option<&dyn DiagStorage> {
            Some(self)
        }
    }

    #[tokio::test]
    async fn data_for_remote_profile_headers_warnings_and_addr_sorting() {
        let pprof_b = encode_sample_pprof(
            &[(1, "tikv.b", "b.rs")],
            &[(1, Some((1, 10)))],
            &[(&[1], &[100])],
            true,
        );
        let pprof_a = encode_sample_pprof(
            &[(1, "tikv.a", "a.rs")],
            &[(1, Some((1, 20)))],
            &[(&[1], &[50])],
            false,
        );
        let mock = ProfileMockStore {
            pd_urls: Vec::new(),
            stores: vec![
                DiagStoreMeta {
                    id: 1,
                    address: "10.0.0.2:20160".to_owned(),
                    status_address: "10.0.0.2:20180".to_owned(),
                    ..DiagStoreMeta::default()
                },
                DiagStoreMeta {
                    id: 2,
                    address: "10.0.0.1:20160".to_owned(),
                    status_address: "10.0.0.1:20180".to_owned(),
                    ..DiagStoreMeta::default()
                },
                // Missing status_address -> exact Go warning message.
                DiagStoreMeta {
                    id: 3,
                    address: "10.0.0.3:20160".to_owned(),
                    status_address: String::new(),
                    ..DiagStoreMeta::default()
                },
                // Malformed body -> warning, never panic.
                DiagStoreMeta {
                    id: 4,
                    address: "10.0.0.4:20160".to_owned(),
                    status_address: "10.0.0.4:20180".to_owned(),
                    ..DiagStoreMeta::default()
                },
                // Non-200 HTTP response -> Go `resp.Status` warning ("404 Not Found").
                DiagStoreMeta {
                    id: 5,
                    address: "10.0.0.5:20160".to_owned(),
                    status_address: "10.0.0.5:20180".to_owned(),
                    ..DiagStoreMeta::default()
                },
            ],
            responses: HashMap::from([
                (
                    (
                        "10.0.0.2:20180".to_owned(),
                        "/debug/pprof/profile?seconds=1".to_owned(),
                    ),
                    Ok(DiagHttpResponse {
                        status: 200,
                        body: pprof_b,
                    }),
                ),
                (
                    (
                        "10.0.0.1:20180".to_owned(),
                        "/debug/pprof/profile?seconds=1".to_owned(),
                    ),
                    Ok(DiagHttpResponse {
                        status: 200,
                        body: pprof_a,
                    }),
                ),
                (
                    (
                        "10.0.0.4:20180".to_owned(),
                        "/debug/pprof/profile?seconds=1".to_owned(),
                    ),
                    Ok(DiagHttpResponse {
                        status: 200,
                        body: b"\x1f\x8bnot-a-valid-gzip".to_vec(),
                    }),
                ),
                (
                    (
                        "10.0.0.5:20180".to_owned(),
                        "/debug/pprof/profile?seconds=1".to_owned(),
                    ),
                    Ok(DiagHttpResponse {
                        status: 404,
                        body: b"404 page not found\n".to_vec(),
                    }),
                ),
            ]),
            seen_headers: Mutex::new(Vec::new()),
        };

        let sc = tidb_sessionctx::stmtctx::new_stmt_ctx();
        let rows = data_for_remote_profile(
            Some(&mock),
            Some(&sc),
            "tikv",
            "/debug/pprof/profile?seconds=1",
            false,
        )
        .await
        .unwrap();

        // Results must be sorted by status_addr ascending with address prepended as column 0.
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0][0].get_bytes(), b"10.0.0.1:20180");
        assert_eq!(rows[0][1].get_bytes(), b"root");
        assert_eq!(rows[1][0].get_bytes(), b"10.0.0.1:20180");
        assert_eq!(String::from_utf8_lossy(rows[1][1].get_bytes()), "└─tikv.a");
        assert_eq!(rows[2][0].get_bytes(), b"10.0.0.2:20180");
        assert_eq!(rows[3][0].get_bytes(), b"10.0.0.2:20180");
        assert_eq!(String::from_utf8_lossy(rows[3][1].get_bytes()), "└─tikv.b");

        // Verify required headers were sent on every remote HTTP call.
        let seen = mock.seen_headers.lock().unwrap();
        assert_eq!(seen.len(), 4);
        for (_, _, hdrs) in seen.iter() {
            assert!(hdrs.contains(&("PD-Allow-follower-handle".to_owned(), "true".to_owned())));
            assert!(hdrs.contains(&("Content-Type".to_owned(), "application/protobuf".to_owned())));
        }

        // Verify all three warnings: missing status address + malformed profile + 404 Not Found.
        let warns: Vec<String> = sc
            .get_warnings()
            .into_iter()
            .map(|w| w.err.to_string())
            .collect();
        assert_eq!(warns.len(), 3, "{warns:?}");
        assert!(
            warns
                .iter()
                .any(|w| w == "TiKV node 10.0.0.3:20160 does not contain status address"),
            "{warns:?}"
        );
        assert!(
            warns.iter().any(|w| w.contains("gzip decode failed")),
            "{warns:?}"
        );
        assert!(
            warns.iter().any(|w| {
                w == "request http://10.0.0.5:20180/debug/pprof/profile?seconds=1 failed: 404 Not Found"
            }),
            "{warns:?}"
        );
    }

    #[tokio::test]
    async fn data_for_remote_profile_pd_goroutines_matches_go() {
        let goroutines = concat!(
            "goroutine 7 [select]:\n",
            "pd.loop()\n",
            "\t/pd/server.go:50 +0x10\n",
        );
        let mock = ProfileMockStore {
            pd_urls: vec!["http://10.0.0.9:2379".to_owned()],
            stores: Vec::new(),
            responses: HashMap::from([
                (
                    ("10.0.0.9:2379".to_owned(), "/pd/api/v1/status".to_owned()),
                    Ok(DiagHttpResponse {
                        status: 200,
                        body: br#"{"version":"v8.5.8","git_hash":"abc","start_timestamp":1}"#
                            .to_vec(),
                    }),
                ),
                (
                    (
                        "10.0.0.9:2379".to_owned(),
                        PD_PPROF_GOROUTINE_DEBUG2.to_owned(),
                    ),
                    Ok(DiagHttpResponse {
                        status: 200,
                        body: goroutines.as_bytes().to_vec(),
                    }),
                ),
            ]),
            seen_headers: Mutex::new(Vec::new()),
        };

        let sc = tidb_sessionctx::stmtctx::new_stmt_ctx();
        let rows = data_for_remote_profile(
            Some(&mock),
            Some(&sc),
            "pd",
            PD_PPROF_GOROUTINE_DEBUG2,
            true,
        )
        .await
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0].get_bytes(), b"10.0.0.9:2379");
        assert_eq!(rows[0][1].get_bytes(), b"pd.loop()");
        assert_eq!(rows[0][2].get_int64(), 7);
        assert_eq!(rows[0][3].get_bytes(), b"select");
        assert_eq!(rows[0][4].get_bytes(), b"/pd/server.go:50 +0x10");
        assert_eq!(sc.warning_count(), 0);
    }
}
