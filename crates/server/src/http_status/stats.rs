//! go-file: pkg/server/handler/optimizor/statistics_handler.go
//! go-file: pkg/statistics/handle/history/history_stats.go
//!
//! HTTP handlers and read-only dump orchestration for `/stats/dump/{db}/{table}` and
//! `/stats/dump/{db}/{table}/{snapshot}` (`D03.2` S3, `specs/D03.2-http-status/spec.md` §5.2).
//!
//! Covers:
//! - `pkg/server/handler/optimizor/statistics_handler.go`: `NewStatsHandler`,
//!   `StatsHandler.{Domain,ServeHTTP}`, `NewStatsHistoryHandler`,
//!   `StatsHistoryHandler.ServeHTTP`, `getSnapshotTableInfo`
//! - `pkg/statistics/handle/history/history_stats.go`: `statsHistoryImpl.CheckHistoricalStatsEnable`
//! - `pkg/statistics/handle/storage/stats_read_writer.go`: `statsReadWriter.{DumpStatsToJSON,
//!   DumpStatsToJSONBySnapshot,DumpHistoricalStatsBySnapshot,
//!   getTableHistoricalStatsToJSONWithFallback,tableHistoricalStatsToJSON,TableStatsToJSON}`

use std::collections::BTreeMap;
use std::sync::Arc;

use tidb_base::Error;
use tidb_base::errors::trace;
use tidb_base::gostd::time::local as local_tz;
use tidb_base::mysql::TypeTimestamp;
use tidb_domain::Domain;
use tidb_infoschema::infoschema_v2::Ctx;
use tidb_infoschema::table::TableRef;
use tidb_model::TableInfo;
use tidb_parser::model::CIStr;
use tidb_sessionctx::variable::go_time_to_ts;
use tidb_sessionctx::variable::names::{TiDBEnableHistoricalStats, TiDBPartitionPruneMode};
use tidb_sessionctx::variable::varsutil::tidb_opt_on;
use tidb_statistics::handle::metrics::{
    inc_dump_historical_stats_failed, inc_dump_historical_stats_success,
};
use tidb_statistics::json_dump::{JsonTable, TIDB_GLOBAL_STATS, gen_json_table_from_stats};
use tidb_types::context::DefaultStmtNoWarningContext;
use tidb_types::time::parse_time;

use super::util::{self, CONTENT_TYPE_JSON, HttpRequest, HttpResponse};

/// Query parameter controlling whether partition stats are dumped under dynamic prune mode.
const DUMP_PARTITION_STATS_QUERY: &str = "dumpPartitionStats";

// glue: Go StatsHandler / StatsHistoryHandler set Content-Type: application/json before calling
// handler.WriteError, so HTTP 400 error responses carry `Content-Type: application/json` with the
// plain-text error body (no trailing newline).
fn write_json_error(err: &str) -> HttpResponse {
    let mut resp = util::write_error(err);
    resp.set_header(util::HEADER_CONTENT_TYPE, CONTENT_TYPE_JSON);
    resp
}

// glue: serialize Option<JsonTable> via Go encoding/json.MarshalIndent(v, "", " ")
fn write_json_table(js: Option<&JsonTable>) -> HttpResponse {
    match js {
        Some(jt) => match jt.marshal_json() {
            Ok(compact) => util::write_data_compact_json(&compact),
            Err(err) => write_json_error(&err.to_string()),
        },
        None => util::write_data_compact_json("null"),
    }
}

// glue: parse Go req.URL.Query()["dumpPartitionStats"] with Go strconv.ParseBool %q error format
fn parse_dump_partition_stats(query: Option<&str>) -> Result<bool, String> {
    let Some(q) = query else {
        return Ok(true);
    };
    let params = util::parse_query_values(Some(q));
    let raw = util::form_get(&params, DUMP_PARTITION_STATS_QUERY);
    if raw.is_empty() {
        return Ok(true);
    }
    util::parse_go_bool(raw).map_err(|_| {
        format!(
            "strconv.ParseBool: parsing {}: invalid syntax",
            tidb_base::gofmt::strconv_quote(raw.as_bytes())
        )
    })
}

/// Go `optimizor.StatsHandler` (`pkg/server/handler/optimizor/statistics_handler.go:38-81`).
pub struct StatsHandler {
    do_: Arc<Domain>,
}

/// Creates a new [`StatsHandler`].
// go: pkg/server/handler/optimizor/statistics_handler.go NewStatsHandler L1
pub fn new_stats_handler(do_: Arc<Domain>) -> StatsHandler {
    StatsHandler { do_ }
}

impl StatsHandler {
    /// Returns the underlying [`Domain`].
    // go: pkg/server/handler/optimizor/statistics_handler.go StatsHandler.Domain L1
    pub fn domain(&self) -> &Arc<Domain> {
        &self.do_
    }

    /// Dumps table statistics as Go-compatible JSON (`GET /stats/dump/{db}/{table}`).
    // go: pkg/server/handler/optimizor/statistics_handler.go StatsHandler.ServeHTTP L1
    pub async fn serve_http(
        &self,
        db_name: &str,
        table_name: &str,
        req: &HttpRequest<'_>,
    ) -> HttpResponse {
        let dump_partition_stats = match parse_dump_partition_stats(req.query) {
            Ok(v) => v,
            Err(err) => return write_json_error(&err),
        };
        let Some(is) = self.do_.info_schema() else {
            return write_json_error("infoschema is not initialized");
        };
        let tbl = match is
            .table_by_name(
                Ctx::background(),
                &CIStr::new(db_name),
                &CIStr::new(table_name),
            )
            .await
        {
            Ok(tbl) => tbl,
            Err(err) => return write_json_error(&err.to_string()),
        };
        match dump_stats_to_json(&self.do_, db_name, tbl.meta(), 0, dump_partition_stats).await {
            Ok(js) => write_json_table(js.as_ref()),
            Err(err) => write_json_error(&err.to_string()),
        }
    }
}

/// Go `optimizor.StatsHistoryHandler` (`pkg/server/handler/optimizor/statistics_handler.go:84-138`).
pub struct StatsHistoryHandler {
    do_: Arc<Domain>,
}

/// Creates a new [`StatsHistoryHandler`].
// go: pkg/server/handler/optimizor/statistics_handler.go NewStatsHistoryHandler L1
pub fn new_stats_history_handler(do_: Arc<Domain>) -> StatsHistoryHandler {
    StatsHistoryHandler { do_ }
}

impl StatsHistoryHandler {
    /// Dumps historical table statistics as Go-compatible JSON
    /// (`GET /stats/dump/{db}/{table}/{snapshot}`).
    // go: pkg/server/handler/optimizor/statistics_handler.go StatsHistoryHandler.ServeHTTP L1
    pub async fn serve_http(
        &self,
        db_name: &str,
        table_name: &str,
        snapshot_str: &str,
    ) -> HttpResponse {
        let enabled = match check_historical_stats_enable(&self.do_) {
            Ok(v) => v,
            Err(err) => return write_json_error(&err.to_string()),
        };
        if !enabled {
            return write_json_error(&format!("{TiDBEnableHistoricalStats} should be enabled"));
        }

        let loc = local_tz();
        let type_ctx = DefaultStmtNoWarningContext.with_location(Arc::clone(&loc));
        let (t, res) = parse_time(&type_ctx, snapshot_str.as_bytes(), TypeTimestamp, 6);
        if let Err(err) = res {
            return write_json_error(&err.to_string());
        }
        let (t1, res) = t.go_time(&loc);
        if let Err(err) = res {
            return write_json_error(&err.to_string());
        }
        let snapshot = go_time_to_ts(&t1);

        let tbl = match get_snapshot_table_info(&self.do_, snapshot, db_name, table_name).await {
            Ok(tbl) => tbl,
            Err(err) => {
                let err_msg = err.to_string();
                tidb_base::log_info!(
                    "fail to get snapshot TableInfo in historical stats API, switch to use latest infoschema",
                    "error" => err_msg.as_str()
                );
                let Some(is) = self.do_.info_schema() else {
                    return write_json_error("infoschema is not initialized");
                };
                match is
                    .table_by_name(
                        Ctx::background(),
                        &CIStr::new(db_name),
                        &CIStr::new(table_name),
                    )
                    .await
                {
                    Ok(tbl) => tbl,
                    Err(err) => return write_json_error(&err.to_string()),
                }
            }
        };

        match dump_historical_stats_by_snapshot(&self.do_, db_name, tbl.meta(), snapshot).await {
            Ok((js, _fallback_tbls)) => write_json_table(js.as_ref()),
            Err(err) => write_json_error(&err.to_string()),
        }
    }
}

/// Resolves `TableRef` at `snapshot` using `Domain::get_snapshot_info_schema`.
// go: pkg/server/handler/optimizor/statistics_handler.go getSnapshotTableInfo L1
async fn get_snapshot_table_info(
    dom: &Domain,
    snapshot: u64,
    db_name: &str,
    tbl_name: &str,
) -> Result<TableRef, Error> {
    let is = dom.get_snapshot_info_schema(snapshot).await?;
    is.table_by_name(
        Ctx::background(),
        &CIStr::new(db_name),
        &CIStr::new(tbl_name),
    )
    .await
}

/// Checks whether global variable `tidb_enable_historical_stats` is enabled.
// go: pkg/statistics/handle/history/history_stats.go statsHistoryImpl.CheckHistoricalStatsEnable L2 (reads live global sysvar cache instead of SysSessionPool)
pub fn check_historical_stats_enable(dom: &Domain) -> Result<bool, Error> {
    let val = dom.get_global_var(TiDBEnableHistoricalStats)?;
    Ok(tidb_opt_on(&val))
}

/// Dumps table statistics to [`JsonTable`] (delegates to [`dump_stats_to_json_by_snapshot`]).
// go: pkg/statistics/handle/storage/stats_read_writer.go statsReadWriter.DumpStatsToJSON L2 (takes snapshot TS directly instead of RestrictedSQLExecutor)
pub async fn dump_stats_to_json(
    dom: &Domain,
    db_name: &str,
    table_info: &TableInfo,
    snapshot: u64,
    dump_partition_stats: bool,
) -> Result<Option<JsonTable>, Error> {
    dump_stats_to_json_by_snapshot(dom, db_name, table_info, snapshot, dump_partition_stats).await
}

/// Dumps table statistics at `snapshot` (or latest when `snapshot == 0`) respecting
/// `tidb_partition_prune_mode` and `dump_partition_stats`.
// go: pkg/statistics/handle/storage/stats_read_writer.go statsReadWriter.DumpStatsToJSONBySnapshot L2 (reads tidb_partition_prune_mode from live global sysvar cache)
pub async fn dump_stats_to_json_by_snapshot(
    dom: &Domain,
    db_name: &str,
    table_info: &TableInfo,
    snapshot: u64,
    dump_partition_stats: bool,
) -> Result<Option<JsonTable>, Error> {
    let prune_mode = dom.get_global_var(TiDBPartitionPruneMode)?;
    let is_dynamic_mode = prune_mode == "dynamic";
    let Some(pi) = table_info.get_partition_info() else {
        return table_stats_to_json(dom, db_name, table_info, table_info.id, snapshot).await;
    };
    let mut partitions = BTreeMap::new();
    // Dump partition stats only if in static mode or dumpPartitionStats is enabled in dynamic mode.
    if !is_dynamic_mode || dump_partition_stats {
        for def in pi.definitions.as_deref().unwrap_or(&[]) {
            let tbl = table_stats_to_json(dom, db_name, table_info, def.id, snapshot)
                .await
                .map_err(trace)?;
            if let Some(tbl) = tbl {
                partitions.insert(def.name.l.clone(), Some(tbl));
            }
        }
    }
    // Dump its global-stats if existed.
    let global_tbl = table_stats_to_json(dom, db_name, table_info, table_info.id, snapshot)
        .await
        .map_err(trace)?;
    if let Some(tbl) = global_tbl {
        partitions.insert(TIDB_GLOBAL_STATS.to_owned(), Some(tbl));
    }
    Ok(Some(JsonTable {
        columns: None,
        indices: None,
        partitions: Some(partitions),
        database_name: db_name.to_owned(),
        table_name: table_info.name.l.clone(),
        ext_stats: None,
        predicate_columns: None,
        count: 0,
        modify_count: 0,
        version: 0,
        is_historical_stats: false,
    }))
}

/// Dumps historical table statistics at `snapshot` from `mysql.stats_meta_history` and
/// `mysql.stats_history`, falling back to latest stats when historical records do not exist.
// go: pkg/statistics/handle/storage/stats_read_writer.go statsReadWriter.DumpHistoricalStatsBySnapshot L1
pub async fn dump_historical_stats_by_snapshot(
    dom: &Domain,
    db_name: &str,
    table_info: &TableInfo,
    snapshot: u64,
) -> Result<(Option<JsonTable>, Vec<String>), Error> {
    let historical_stats_enabled = check_historical_stats_enable(dom).map_err(|err| {
        tidb_base::errors::new(format!("check {TiDBEnableHistoricalStats} failed: {err}"))
    })?;
    if !historical_stats_enabled {
        return Err(tidb_base::errors::new(format!(
            "{TiDBEnableHistoricalStats} should be enabled"
        )));
    }

    let res = dump_historical_stats_by_snapshot_inner(dom, db_name, table_info, snapshot).await;
    if res.is_ok() {
        inc_dump_historical_stats_success();
    } else {
        inc_dump_historical_stats_failed();
    }
    res
}

// glue: inner body of DumpHistoricalStatsBySnapshot so success/fail metrics mirror Go's defer
async fn dump_historical_stats_by_snapshot_inner(
    dom: &Domain,
    db_name: &str,
    table_info: &TableInfo,
    snapshot: u64,
) -> Result<(Option<JsonTable>, Vec<String>), Error> {
    let mut fallback_tbls = Vec::new();
    let Some(pi) = table_info.get_partition_info() else {
        let (jt, fallback) = get_table_historical_stats_to_json_with_fallback(
            dom,
            db_name,
            table_info,
            table_info.id,
            snapshot,
        )
        .await?;
        if fallback {
            fallback_tbls.push(format!("{}.{}", db_name, table_info.name.o));
        }
        return Ok((jt, fallback_tbls));
    };

    let mut partitions = BTreeMap::new();
    for def in pi.definitions.as_deref().unwrap_or(&[]) {
        let (tbl, fallback) = get_table_historical_stats_to_json_with_fallback(
            dom, db_name, table_info, def.id, snapshot,
        )
        .await
        .map_err(trace)?;
        if fallback {
            fallback_tbls.push(format!("{}.{} {}", db_name, table_info.name.o, def.name.o));
        }
        partitions.insert(def.name.l.clone(), tbl);
    }
    let (global_tbl, fallback) = get_table_historical_stats_to_json_with_fallback(
        dom,
        db_name,
        table_info,
        table_info.id,
        snapshot,
    )
    .await?;
    if fallback {
        fallback_tbls.push(format!("{}.{} global", db_name, table_info.name.o));
    }
    if let Some(tbl) = global_tbl {
        partitions.insert(TIDB_GLOBAL_STATS.to_owned(), Some(tbl));
    }
    Ok((
        Some(JsonTable {
            columns: None,
            indices: None,
            partitions: Some(partitions),
            database_name: db_name.to_owned(),
            table_name: table_info.name.l.clone(),
            ext_stats: None,
            predicate_columns: None,
            count: 0,
            modify_count: 0,
            version: 0,
            is_historical_stats: false,
        }),
        fallback_tbls,
    ))
}

/// Tries to read historical stats for `physical_id` at `snapshot`; if absent, falls back to the
/// latest stats (`snapshot = 0`) and reports `fallback = snapshot != 0`.
// go: pkg/statistics/handle/storage/stats_read_writer.go statsReadWriter.getTableHistoricalStatsToJSONWithFallback L1
async fn get_table_historical_stats_to_json_with_fallback(
    dom: &Domain,
    db_name: &str,
    table_info: &TableInfo,
    physical_id: i64,
    snapshot: u64,
) -> Result<(Option<JsonTable>, bool), Error> {
    if let Some(jt) = table_historical_stats_to_json(dom, physical_id, snapshot).await? {
        return Ok((Some(jt), false));
    }
    let jt = table_stats_to_json(dom, db_name, table_info, physical_id, 0).await?;
    let fallback = snapshot != 0;
    Ok((jt, fallback))
}

/// Reads historical stats for `physical_id` at or before `snapshot` via direct KV scan.
// go: pkg/statistics/handle/storage/stats_read_writer.go statsReadWriter.tableHistoricalStatsToJSON L2 (delegates to Domain::table_historical_stats_to_json direct KV scan instead of SysSessionPool)
async fn table_historical_stats_to_json(
    dom: &Domain,
    physical_id: i64,
    snapshot: u64,
) -> Result<Option<JsonTable>, Error> {
    dom.table_historical_stats_to_json(physical_id, snapshot)
        .await
}

/// Loads full table statistics, stats meta, and predicate column usage for `physical_id` at
/// `snapshot` (or latest when `snapshot == 0`) and converts them to [`JsonTable`].
// go: pkg/statistics/handle/storage/stats_read_writer.go statsReadWriter.TableStatsToJSON L2 (uses StatsReader + direct KV column_stats_usage instead of SysSessionPool)
pub async fn table_stats_to_json(
    dom: &Domain,
    db_name: &str,
    table_info: &TableInfo,
    physical_id: i64,
    snapshot: u64,
) -> Result<Option<JsonTable>, Error> {
    let stats_handle = dom
        .stats_handle()
        .ok_or_else(|| tidb_base::errors::new("stats handle is not initialized"))?;
    let reader = stats_handle.stats_reader();
    let Some(mut tbl) = reader
        .table_stats_from_storage(table_info, physical_id, true, snapshot)
        .await?
    else {
        return Ok(None);
    };
    let (version, modify_count, realtime_count) = reader
        .stats_meta_by_table_id_from_storage(physical_id, snapshot)
        .await?;
    tbl.version = version;
    tbl.modify_count = modify_count;
    tbl.realtime_count = realtime_count;

    let col_stats_usage = dom.load_column_stats_usage_for_table(physical_id).await?;
    let json_tbl = gen_json_table_from_stats(db_name, table_info, &tbl, Some(&col_stats_usage))?;
    Ok(Some(json_tbl))
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    struct NoopStorage;

    impl tidb_kv::kv::Storage for NoopStorage {
        fn begin<'a>(
            &'a self,
            _: &'a [tidb_kv::kv::TxnOption],
        ) -> tidb_kv::kv::KvFuture<'a, Box<dyn tidb_kv::kv::Transaction>> {
            unimplemented!("unused")
        }
        fn get_snapshot(&self, _: tidb_kv::version::Version) -> Arc<dyn tidb_kv::kv::Snapshot> {
            unimplemented!("unused")
        }
        fn get_client(&self) -> Arc<dyn tidb_kv::kv::Client> {
            unimplemented!("unused")
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "noop-stats-test".to_owned()
        }
        fn current_version<'a>(
            &'a self,
            _: &'a str,
        ) -> tidb_kv::kv::KvFuture<'a, tidb_kv::version::Version> {
            Box::pin(async { Ok(tidb_kv::version::new_version(100)) })
        }
        fn name(&self) -> String {
            "noop".to_owned()
        }
        fn describe(&self) -> String {
            "noop".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
    }

    pub(in super::super) fn new_test_domain() -> Arc<Domain> {
        Arc::new(tidb_domain::domain::new_domain(Arc::new(NoopStorage)))
    }

    #[test]
    fn parse_dump_partition_stats_matches_go_strconv_parse_bool() {
        assert_eq!(parse_dump_partition_stats(None), Ok(true));
        assert_eq!(
            parse_dump_partition_stats(Some("dumpPartitionStats=")),
            Ok(true)
        );
        assert_eq!(
            parse_dump_partition_stats(Some("dumpPartitionStats=false")),
            Ok(false)
        );
        assert_eq!(
            parse_dump_partition_stats(Some("dumpPartitionStats=0")),
            Ok(false)
        );
        assert_eq!(
            parse_dump_partition_stats(Some("dumpPartitionStats=TRUE")),
            Ok(true)
        );
        assert_eq!(
            parse_dump_partition_stats(Some("dumpPartitionStats=abc")),
            Err("strconv.ParseBool: parsing \"abc\": invalid syntax".to_owned())
        );
        // Must preserve valid dumpPartitionStats when another query pair is malformed or uses `;`.
        assert_eq!(
            parse_dump_partition_stats(Some("dumpPartitionStats=false&x=%zz")),
            Ok(false)
        );
        assert_eq!(
            parse_dump_partition_stats(Some("a;b&dumpPartitionStats=false")),
            Ok(false)
        );
        // Must quote control characters with Go `%q` (`\x01`, not Rust `\u{1}`).
        assert_eq!(
            parse_dump_partition_stats(Some("dumpPartitionStats=%01")),
            Err("strconv.ParseBool: parsing \"\\x01\": invalid syntax".to_owned())
        );
    }

    #[test]
    fn write_json_error_sets_application_json_and_400_with_no_newline() {
        let resp = write_json_error("tidb_enable_historical_stats should be enabled");
        assert_eq!(resp.status, 400);
        assert_eq!(resp.header("Content-Type"), Some(CONTENT_TYPE_JSON));
        assert_eq!(
            resp.body_str(),
            "tidb_enable_historical_stats should be enabled"
        );
    }

    #[test]
    fn write_json_table_none_emits_null() {
        let resp = write_json_table(None);
        assert_eq!(resp.status, 200);
        assert_eq!(resp.header("Content-Type"), Some(CONTENT_TYPE_JSON));
        assert_eq!(resp.body_str(), "null");
    }

    #[tokio::test]
    async fn stats_handlers_and_dump_helpers_enforce_errors_without_silent_fallbacks() {
        use std::collections::HashMap;
        use tidb_infoschema::builder::new_builder;
        use tidb_infoschema::infoschema_v2::new_data;
        use tidb_model::{DBInfo, StatePublic};

        let dom = new_test_domain();
        let sh = new_stats_handler(Arc::clone(&dom));
        let shh = new_stats_history_handler(Arc::clone(&dom));
        let empty_req = HttpRequest {
            method: "GET",
            path: "/stats/dump/test/t1",
            query: None,
            content_type: None,
            body: b"",
        };

        // 1. Invalid dumpPartitionStats with control char returns Go %q error text.
        let bad_q = HttpRequest {
            query: Some("dumpPartitionStats=%01"),
            ..empty_req
        };
        let r_bad = sh.serve_http("test", "t1", &bad_q).await;
        assert_eq!(r_bad.status, 400);
        assert_eq!(r_bad.header("Content-Type"), Some(CONTENT_TYPE_JSON));
        assert_eq!(
            r_bad.body_str(),
            "strconv.ParseBool: parsing \"\\x01\": invalid syntax"
        );

        // 2. Uninitialized infoschema returns 400 application/json.
        let r_nois = sh.serve_http("test", "t1", &empty_req).await;
        assert_eq!(r_nois.status, 400);
        assert_eq!(r_nois.body_str(), "infoschema is not initialized");

        // 3. Populate infoschema with `test.t1`; uninitialized SysVarCache MUST return an error
        //    from `dump_stats_to_json_by_snapshot` (no silent "dynamic" default!).
        let t1 = TableInfo {
            id: 42,
            dbid: 1,
            name: CIStr::new("t1"),
            state: StatePublic,
            ..TableInfo::default()
        };
        let mut db = DBInfo {
            id: 1,
            name: CIStr::new("test"),
            state: StatePublic,
            ..DBInfo::default()
        };
        db.deprecated.tables = Some(vec![Arc::new(t1.clone())]);
        let mut builder = new_builder(None, None, new_data());
        let _ = builder
            .init_with_db_infos(vec![db], Vec::new(), Vec::new(), 10)
            .await;
        let is = Arc::new(builder.build(100).await);
        dom.info_cache().insert(is, 100);

        let prune_err = dump_stats_to_json_by_snapshot(&dom, "test", &t1, 0, true)
            .await
            .unwrap_err();
        assert!(
            !prune_err
                .to_string()
                .contains("stats handle is not initialized"),
            "must fail on missing tidb_partition_prune_mode before touching stats handle: {prune_err}"
        );

        // 4. StatsHandler::serve_http propagates unknown-table error as 400 application/json.
        let r_missing = sh.serve_http("test", "nosuch", &empty_req).await;
        assert_eq!(r_missing.status, 400);
        assert_eq!(r_missing.header("Content-Type"), Some(CONTENT_TYPE_JSON));
        assert!(
            r_missing
                .body_str()
                .contains("Table 'test.nosuch' doesn't exist"),
            "{}",
            r_missing.body_str()
        );

        // 5. Rebuild SysVarCache with historical stats OFF -> both serve_http and
        //    dump_historical_stats_by_snapshot return `tidb_enable_historical_stats should be enabled`.
        let mut vars = HashMap::new();
        vars.insert("tidb_enable_historical_stats".to_owned(), "OFF".to_owned());
        vars.insert("tidb_partition_prune_mode".to_owned(), "dynamic".to_owned());
        dom.sys_var_cache()
            .rebuild(None, &mut || Ok(vars.clone()))
            .unwrap();

        let r_off = shh.serve_http("test", "t1", "2025-01-01 00:00:00").await;
        assert_eq!(r_off.status, 400);
        assert_eq!(
            r_off.body_str(),
            "tidb_enable_historical_stats should be enabled"
        );

        let direct_off = dump_historical_stats_by_snapshot(&dom, "test", &t1, 100)
            .await
            .unwrap_err();
        assert_eq!(
            direct_off.to_string(),
            "tidb_enable_historical_stats should be enabled"
        );

        // 6. Now dump_stats_to_json_by_snapshot passes prune-mode lookup and reaches stats_handle check.
        let handle_err = dump_stats_to_json_by_snapshot(&dom, "test", &t1, 0, false)
            .await
            .unwrap_err();
        assert_eq!(handle_err.to_string(), "stats handle is not initialized");

        // 7. Enable historical stats -> StatsHistoryHandler validates datetime format.
        vars.insert("tidb_enable_historical_stats".to_owned(), "ON".to_owned());
        dom.sys_var_cache()
            .rebuild(None, &mut || Ok(vars.clone()))
            .unwrap();
        let r_bad_ts = shh.serve_http("test", "t1", "not-a-time").await;
        assert_eq!(r_bad_ts.status, 400);
        assert!(
            r_bad_ts
                .body_str()
                .contains("[types:1292]Incorrect datetime value"),
            "{}",
            r_bad_ts.body_str()
        );
    }
}
