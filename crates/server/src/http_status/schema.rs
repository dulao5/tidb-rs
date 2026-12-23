//! go-file: pkg/server/handler/tikvhandler/tikv_handler.go
//!
//! HTTP status-port schema, db-table, and schema_storage handlers (block `D03.2` S1b):
//! - `GET /schema`, `/schema/{db}`, `/schema/{db}/{table}`, `/schema?table_id=...`,
//!   `/schema?table_ids=...`, `/schema/{db}?id_name_only=true`
//! - `GET /db-table/{tableID}`
//! - `GET /schema_storage`, `/schema_storage/{db}`, `/schema_storage/{db}/{table}`

use std::collections::BTreeMap;
use std::sync::Arc;

use serde::Serialize;
use tidb_base::Error;
use tidb_base::errors;
use tidb_base::gofmt::Arg;
use tidb_base::gostd::strconv::atoi;
use tidb_infoschema::InfoSchemaV2;
use tidb_infoschema::error::{ErrDatabaseNotExists, ErrTableNotExists};
use tidb_infoschema::infoschema::schema_by_table;
use tidb_infoschema::infoschema_v2::Ctx;
use tidb_model::{DBInfo, TableInfo, TableNameInfo};
use tidb_parser::model::CIStr;
use tidb_statistics::handle::Handle as StatsHandle;
use tidb_statistics::handle::cache::StatsTableRowCache;

use crate::coprocessor::InfoSchemaProvider;

use super::util::{
    CONTENT_TYPE_JSON, HttpRequest, HttpResponse, form_get, indent_go_json_1, parse_form_values,
    write_data, write_data_compact_json, write_error,
};

/// Query parameter name for single table ID lookup on `GET /schema`.
const TABLE_ID_QUERY: &str = "table_id";
/// Query parameter name for comma-separated table ID lookup on `GET /schema`.
const TABLE_IDS_QUERY: &str = "table_ids";
/// Query parameter name for `id_name_only=true` on `GET /schema/{db}`.
const ID_NAME_ONLY: &str = "id_name_only";

/// Empty fallback row-stats cache when running without a live [`StatsHandle`].
static EMPTY_ROW_STATS_CACHE: std::sync::LazyLock<StatsTableRowCache> =
    std::sync::LazyLock::new(StatsTableRowCache::new);

/// Parses a decimal integer matching Go `strconv.Atoi` error wording.
// glue: Go strconv.Atoi wrapper returning error string
fn atoi_go(s: &str) -> Result<i64, String> {
    let (v, res) = atoi(s.as_bytes());
    match res {
        Ok(()) => Ok(v),
        Err(err_bytes) => Err(String::from_utf8_lossy(&err_bytes).into_owned()),
    }
}

/// Go `tikvhandler.SchemaTableStorage` (`pkg/server/handler/tikvhandler/tikv_handler.go:756-765`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SchemaTableStorage {
    pub table_schema: String,
    pub table_name: String,
    pub table_rows: i64,
    pub avg_row_length: i64,
    pub data_length: i64,
    pub max_data_length: i64,
    pub index_length: i64,
    pub data_free: i64,
}

/// Go `tikvhandler.SchemaHandler` (`pkg/server/handler/tikvhandler/tikv_handler.go:84-91, 943-1019`).
#[derive(Clone)]
pub struct SchemaHandler {
    info_schema_fn: Option<InfoSchemaProvider>,
}

/// Go `tikvhandler.NewSchemaHandler` (`pkg/server/handler/tikvhandler/tikv_handler.go:89-91`).
// go: NewSchemaHandler L2 (takes InfoSchemaProvider instead of Go TikvHandlerTool)
pub fn new_schema_handler(info_schema_fn: Option<InfoSchemaProvider>) -> SchemaHandler {
    SchemaHandler { info_schema_fn }
}

impl SchemaHandler {
    // glue: resolves injected InfoSchemaProvider
    fn schema(&self) -> Result<Arc<InfoSchemaV2>, Error> {
        self.info_schema_fn
            .as_ref()
            .map(|f| f())
            .ok_or_else(|| errors::new("info schema unavailable"))
    }

    /// Go `SchemaHandler.ServeHTTP` (`pkg/server/handler/tikvhandler/tikv_handler.go:943-1019`).
    // go: SchemaHandler.ServeHTTP L1
    pub async fn serve_http(
        &self,
        db_name: Option<&str>,
        table_name: Option<&str>,
        req: &HttpRequest<'_>,
    ) -> HttpResponse {
        let schema = match self.schema() {
            Ok(s) => s,
            Err(err) => return write_error(&err.to_string()),
        };

        let form = parse_form_values(req.query, req.content_type, req.body);

        if let Some(db_name) = db_name {
            let c_db_name = CIStr::new(db_name);
            if let Some(table_name) = table_name {
                let c_table_name = CIStr::new(table_name);
                return match schema
                    .table_by_name(Ctx::background(), &c_db_name, &c_table_name)
                    .await
                {
                    Ok(tbl) => match tbl.meta().marshal_json() {
                        Ok(js) => write_data_compact_json(&js),
                        Err(err) => write_error(&err.to_string()),
                    },
                    Err(err) => write_error(&err.to_string()),
                };
            }

            if schema.schema_exists(&c_db_name) {
                if form_get(&form, ID_NAME_ONLY) == "true" {
                    let tbs = schema
                        .schema_simple_table_infos(&c_db_name)
                        .unwrap_or_default();
                    return write_db_simple_tables_data(&tbs);
                }
                return match schema
                    .schema_table_infos(Ctx::background(), &c_db_name)
                    .await
                {
                    Ok(tbs) => write_db_tables_data(tbs.as_deref().unwrap_or(&[])),
                    Err(err) => write_error(&err.to_string()),
                };
            }
            let err =
                ErrDatabaseNotExists.gen_with_stack_by_args(vec![Arg::from(db_name.to_owned())]);
            return write_error(&err.to_string());
        }

        let table_id = form_get(&form, TABLE_ID_QUERY);
        if !table_id.is_empty() {
            return match get_table_by_id_str(&schema, table_id).await {
                Ok(tbl) => match tbl.marshal_json() {
                    Ok(js) => write_data_compact_json(&js),
                    Err(err) => write_error(&err.to_string()),
                },
                Err(err) => write_error(&err.to_string()),
            };
        }

        let table_ids_str = form_get(&form, TABLE_IDS_QUERY);
        if !table_ids_str.is_empty() {
            // Go `encoding/json` encodes `map[int64]*model.TableInfo` with keys sorted
            // lexicographically by their decimal string representation (`"10"` before `"2"`).
            let mut data: BTreeMap<String, String> = BTreeMap::new();
            for tid_str in table_ids_str.split(',') {
                if let Ok(tbl) = get_table_by_id_str(&schema, tid_str).await
                    && let Ok(js) = tbl.marshal_json()
                {
                    data.insert(tbl.id.to_string(), js);
                }
            }
            if data.is_empty() {
                return write_error("All tables are not found");
            }
            let mut compact = String::from("{");
            for (idx, (k, v)) in data.iter().enumerate() {
                if idx > 0 {
                    compact.push(',');
                }
                compact.push('"');
                compact.push_str(k);
                compact.push_str("\":");
                compact.push_str(v);
            }
            compact.push('}');
            return write_data_compact_json(&compact);
        }

        let schemas = schema.all_schemas();
        match marshal_db_infos_compact(&schemas) {
            Ok(compact) => write_data_compact_json(&compact),
            Err(err) => write_error(&err.to_string()),
        }
    }
}

// glue: serializes DBInfo slice via Go-compatible marshal_json
fn marshal_db_infos_compact(dbs: &[Arc<DBInfo>]) -> Result<String, Error> {
    let mut out = String::from("[");
    for (idx, db) in dbs.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(&db.marshal_json()?);
    }
    out.push(']');
    Ok(out)
}

/// Go `tikvhandler.WriteDBTablesData` (`pkg/server/handler/tikvhandler/tikv_handler.go:883-889`).
// go: WriteDBTablesData L1
pub fn write_db_tables_data(tbs: &[Arc<TableInfo>]) -> HttpResponse {
    let mut items = Vec::with_capacity(tbs.len());
    for tb in tbs {
        match tb.marshal_json() {
            Ok(js) => items.push(js),
            Err(err) => {
                let err_s = err.to_string();
                tidb_base::log_error!("marshal TableInfo failed", "error" => err_s.as_str());
                return HttpResponse::with_text(200, CONTENT_TYPE_JSON, "[]");
            }
        }
    }
    manual_write_json_array(&items)
}

/// Go `tikvhandler.manualWriteJSONArray` (`pkg/server/handler/tikvhandler/tikv_handler.go:895-932`):
/// formats each element with 1-space indent at column 0 (`[\n{\n ...},\n{\n ...}\n]`), matching
/// Go's streaming writer verbatim (and returning `[]` when empty).
// go: manualWriteJSONArray L1
pub fn manual_write_json_array(compact_items: &[String]) -> HttpResponse {
    if compact_items.is_empty() {
        return HttpResponse::with_text(200, CONTENT_TYPE_JSON, "[]");
    }
    let mut out = String::from("[\n");
    for (idx, item) in compact_items.iter().enumerate() {
        if idx > 0 {
            out.push_str(",\n");
        }
        out.push_str(&indent_go_json_1(item));
    }
    out.push_str("\n]");
    HttpResponse::with_text(200, CONTENT_TYPE_JSON, out)
}

#[derive(Serialize)]
struct CiStrJson<'a> {
    #[serde(rename = "O")]
    o: &'a str,
    #[serde(rename = "L")]
    l: &'a str,
}

#[derive(Serialize)]
struct TableNameInfoJson<'a> {
    id: i64,
    name: CiStrJson<'a>,
}

/// Go `tikvhandler.writeDBSimpleTablesData` (`pkg/server/handler/tikvhandler/tikv_handler.go:934-940`).
// go: writeDBSimpleTablesData L1
pub fn write_db_simple_tables_data(tbs: &[TableNameInfo]) -> HttpResponse {
    let mut items = Vec::with_capacity(tbs.len());
    for tb in tbs {
        let dto = TableNameInfoJson {
            id: tb.id,
            name: CiStrJson {
                o: &tb.name.o,
                l: &tb.name.l,
            },
        };
        match serde_json::to_string(&dto) {
            Ok(js) => items.push(super::util::go_escape_json_html(&js)),
            Err(err) => {
                let err_s = err.to_string();
                tidb_base::log_error!("marshal TableNameInfo failed", "error" => err_s.as_str());
                return HttpResponse::with_text(200, CONTENT_TYPE_JSON, "[]");
            }
        }
    }
    manual_write_json_array(&items)
}

/// Go `tikvhandler.getTableByIDStr` (`pkg/server/handler/tikvhandler/tikv_handler.go:1021-1038`).
// go: getTableByIDStr L1
pub async fn get_table_by_id_str(
    schema: &InfoSchemaV2,
    table_id: &str,
) -> Result<Arc<TableInfo>, Error> {
    let tid = atoi_go(table_id).map_err(errors::new)?;
    if tid < 0 {
        return Err(table_id_not_exists_err(table_id));
    }
    if let Some(tbl) = schema.table_by_id(Ctx::background(), tid).await {
        return Ok(Arc::clone(tbl.meta()));
    }
    let (tbl, _, _) = schema.find_table_by_partition_id(tid).await;
    match tbl {
        Some(t) => Ok(Arc::clone(t.meta())),
        None => Err(table_id_not_exists_err(table_id)),
    }
}

// glue: constructs ErrTableNotExists for missing table ID
fn table_id_not_exists_err(table_id: &str) -> Error {
    ErrTableNotExists.gen_with_stack(
        "Table which ID = %s does not exist.",
        vec![Arg::from(table_id.to_owned())],
    )
}

/// Go `tikvhandler.DBTableHandler` (`pkg/server/handler/tikvhandler/tikv_handler.go:104-111, 1804-1844`).
#[derive(Clone)]
pub struct DBTableHandler {
    info_schema_fn: Option<InfoSchemaProvider>,
}

/// Go `tikvhandler.NewDBTableHandler` (`pkg/server/handler/tikvhandler/tikv_handler.go:109-111`).
// go: NewDBTableHandler L2 (takes InfoSchemaProvider instead of Go TikvHandlerTool)
pub fn new_db_table_handler(info_schema_fn: Option<InfoSchemaProvider>) -> DBTableHandler {
    DBTableHandler { info_schema_fn }
}

impl DBTableHandler {
    // glue: resolves injected InfoSchemaProvider
    fn schema(&self) -> Result<Arc<InfoSchemaV2>, Error> {
        self.info_schema_fn
            .as_ref()
            .map(|f| f())
            .ok_or_else(|| errors::new("info schema unavailable"))
    }

    /// Go `DBTableHandler.ServeHTTP` (`pkg/server/handler/tikvhandler/tikv_handler.go:1804-1844`).
    // go: DBTableHandler.ServeHTTP L1
    pub async fn serve_http(&self, table_id: &str) -> HttpResponse {
        let Ok(physical_id) = atoi_go(table_id) else {
            return write_error(&format!("Wrong tableID: {table_id}"));
        };
        let schema = match self.schema() {
            Ok(s) => s,
            Err(err) => return write_error(&err.to_string()),
        };

        let schema_version = schema.schema_meta_version();
        if let Some(tbl) = schema.table_by_id(Ctx::background(), physical_id).await {
            let tbl_info = tbl.meta();
            let Some(db_info) = schema_by_table(schema.as_ref(), Some(tbl_info.as_ref())).await
            else {
                tidb_base::log_error!(
                    "can not find the database of the table",
                    "table id" => tbl_info.id,
                    "table name" => tbl_info.name.l.as_str()
                );
                return write_error(&table_id_not_exists_err(table_id).to_string());
            };
            return write_db_table_info(&db_info, tbl_info, schema_version);
        }

        let (tbl, db_info, _) = schema.find_table_by_partition_id(physical_id).await;
        let (Some(tbl), Some(db_info)) = (tbl, db_info) else {
            return write_error(&table_id_not_exists_err(table_id).to_string());
        };
        write_db_table_info(&db_info, tbl.meta(), schema_version)
    }
}

// glue: formats db_table_info JSON payload via Go marshal_json
fn write_db_table_info(
    db_info: &DBInfo,
    table_info: &TableInfo,
    schema_version: i64,
) -> HttpResponse {
    let db_json = match db_info.marshal_json() {
        Ok(js) => js,
        Err(err) => return write_error(&err.to_string()),
    };
    let tbl_json = match table_info.marshal_json() {
        Ok(js) => js,
        Err(err) => return write_error(&err.to_string()),
    };
    let compact = format!(
        r#"{{"db_info":{db_json},"table_info":{tbl_json},"schema_version":{schema_version}}}"#
    );
    write_data_compact_json(&compact)
}

/// Go `tikvhandler.SchemaStorageHandler` (`pkg/server/handler/tikvhandler/tikv_handler.go:94-101, 767-875`).
#[derive(Clone)]
pub struct SchemaStorageHandler {
    info_schema_fn: Option<InfoSchemaProvider>,
    stats_handle: Option<Arc<StatsHandle>>,
}

/// Go `tikvhandler.NewSchemaStorageHandler` (`pkg/server/handler/tikvhandler/tikv_handler.go:99-101`).
// go: NewSchemaStorageHandler L2 (takes InfoSchemaProvider + StatsHandle instead of Go TikvHandlerTool)
pub fn new_schema_storage_handler(
    info_schema_fn: Option<InfoSchemaProvider>,
    stats_handle: Option<Arc<StatsHandle>>,
) -> SchemaStorageHandler {
    SchemaStorageHandler {
        info_schema_fn,
        stats_handle,
    }
}

impl SchemaStorageHandler {
    // glue: resolves injected InfoSchemaProvider
    fn schema(&self) -> Result<Arc<InfoSchemaV2>, Error> {
        self.info_schema_fn
            .as_ref()
            .map(|f| f())
            .ok_or_else(|| errors::new("info schema unavailable"))
    }

    /// Go `SchemaStorageHandler.ServeHTTP` (`pkg/server/handler/tikvhandler/tikv_handler.go:827-875`).
    ///
    /// Guards against an unexpectedly empty `results` slice for single-table requests with HTTP
    /// `400 Bad Request` (`"table storage info not found"`) instead of Go's `results[0]` panic
    /// (`docs/compatibility.md`, `go-bug-fixed`).
    // go: SchemaStorageHandler.ServeHTTP L1
    pub async fn serve_http(
        &self,
        db_param: Option<&str>,
        table_param: Option<&str>,
    ) -> HttpResponse {
        let schema = match self.schema() {
            Ok(s) => s,
            Err(err) => return write_error(&err.to_string()),
        };

        let mut db_name: Option<CIStr> = None;
        let mut table_name: Option<CIStr> = None;
        let mut is_single = false;

        if let Some(req_db_name) = db_param {
            let c_db_name = CIStr::new(req_db_name);
            let Some(schema_info) = schema.schema_by_name(&c_db_name) else {
                let err = ErrDatabaseNotExists
                    .gen_with_stack_by_args(vec![Arg::from(req_db_name.to_owned())]);
                return write_error(&err.to_string());
            };
            db_name = Some(schema_info.name.clone());

            if let Some(req_table_name) = table_param {
                let c_table_name = CIStr::new(req_table_name);
                match schema
                    .table_by_name(Ctx::background(), &c_db_name, &c_table_name)
                    .await
                {
                    Ok(tbl) => {
                        table_name = Some(tbl.meta().name.clone());
                        is_single = true;
                    }
                    Err(err) => return write_error(&err.to_string()),
                }
            }
        }

        match get_schema_tables_storage_info(
            &schema,
            self.stats_handle.as_deref(),
            db_name.as_ref(),
            table_name.as_ref(),
        )
        .await
        {
            Ok(results) => {
                if is_single {
                    match results.first() {
                        Some(first) => write_data(first),
                        None => write_error("table storage info not found"),
                    }
                } else {
                    write_data(&results)
                }
            }
            Err(err) => write_error(&err.to_string()),
        }
    }
}

/// Go `tikvhandler.getSchemaTablesStorageInfo` (`pkg/server/handler/tikvhandler/tikv_handler.go:767-824`):
/// computes the exact `INFORMATION_SCHEMA.TABLES` storage columns (`TABLE_SCHEMA`, `TABLE_NAME`,
/// `TABLE_ROWS`, `AVG_ROW_LENGTH`, `DATA_LENGTH`, `MAX_DATA_LENGTH`, `INDEX_LENGTH`, `DATA_FREE`)
/// using the live `InfoSchemaV2` and `StatsTableRowCache::estimate_data_length` (identical to
/// `tidb-executor`'s `memtableRetriever.setDataFromTables`).
// go: getSchemaTablesStorageInfo L2 (reads InfoSchemaV2 + StatsTableRowCache directly instead of internal SQL session)
pub async fn get_schema_tables_storage_info(
    schema: &InfoSchemaV2,
    stats_handle: Option<&StatsHandle>,
    db_filter: Option<&CIStr>,
    table_filter: Option<&CIStr>,
) -> Result<Vec<SchemaTableStorage>, Error> {
    let mut target_pairs: Vec<(CIStr, Arc<TableInfo>)> = Vec::new();
    let dbs: Vec<Arc<DBInfo>> = match db_filter {
        Some(db) => schema.schema_by_name(db).into_iter().collect(),
        None => {
            // Match Go `InfoSchemaBaseExtractor.ListSchemas`
            // (`pkg/planner/core/memtable_infoschema_extractor.go:120-124`):
            // sort all schemas ascending by lowercase schema name.
            let mut all = schema.all_schemas();
            all.sort_by(|a, b| a.name.l.cmp(&b.name.l));
            all
        }
    };

    for db in dbs {
        if let Some(tbl_name) = table_filter {
            if let Ok(tbl) = schema
                .table_by_name(Ctx::background(), &db.name, tbl_name)
                .await
            {
                target_pairs.push((db.name.clone(), Arc::clone(tbl.meta())));
            }
        } else {
            let tbs = schema
                .schema_table_infos(Ctx::background(), &db.name)
                .await?
                .unwrap_or_default();
            for tbl in tbs {
                target_pairs.push((db.name.clone(), tbl));
            }
        }
    }

    if let Some(handle) = stats_handle
        && !target_pairs.is_empty()
    {
        let mut table_ids = Vec::with_capacity(target_pairs.len());
        for (_, tbl) in &target_pairs {
            if let Some(pi) = tbl.get_partition_info() {
                for def in pi.definitions.iter().flatten() {
                    table_ids.push(def.id);
                }
            }
            table_ids.push(tbl.id);
        }
        if let Err(err) = handle.update_table_row_stats_cache(&table_ids).await {
            let err_s = err.to_string();
            tidb_base::log_warn!(
                "cannot update stats cache for tables",
                "error" => err_s.as_str()
            );
        }
    }

    let row_cache: &StatsTableRowCache = stats_handle
        .map(|h| h.table_row_stats_cache().as_ref())
        .unwrap_or(&EMPTY_ROW_STATS_CACHE);

    let mut messages = Vec::with_capacity(target_pairs.len());
    for (db_name, tbl) in target_pairs {
        let (table_rows, avg_row_length, data_length, index_length) = if tbl.is_view() {
            // In Go `INFORMATION_SCHEMA.TABLES`, views store SQL NULL for storage columns,
            // and `chunk.Row.GetInt64` returns 0.
            (0i64, 0i64, 0i64, 0i64)
        } else {
            let (rows, avg, data, idx) = row_cache.estimate_data_length(&tbl);
            (rows as i64, avg as i64, data as i64, idx as i64)
        };
        messages.push(SchemaTableStorage {
            table_schema: db_name.o,
            table_name: tbl.name.o.clone(),
            table_rows,
            avg_row_length,
            data_length,
            max_data_length: 0,
            index_length,
            data_free: 0,
        });
    }

    Ok(messages)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::mysql;
    use tidb_infoschema::builder::new_builder;
    use tidb_infoschema::infoschema_v2::new_data;
    use tidb_model::{
        ColumnInfo, PartitionDefinition, PartitionInfo, StatePublic, TableInfo, ViewInfo,
    };
    use tidb_types::field_type::new_field_type;

    fn req<'a>(path: &'a str, query: Option<&'a str>) -> HttpRequest<'a> {
        HttpRequest {
            method: "GET",
            path,
            query,
            content_type: None,
            body: b"",
        }
    }

    async fn build_test_is() -> Arc<InfoSchemaV2> {
        let mut c_id_ft = new_field_type(mysql::TypeLonglong);
        c_id_ft.add_flag(mysql::PriKeyFlag);
        let c_id = ColumnInfo {
            id: 1,
            name: CIStr::new("id"),
            offset: 0,
            field_type: c_id_ft,
            state: StatePublic,
            ..Default::default()
        };

        let t1 = TableInfo {
            id: 2,
            dbid: 1,
            name: CIStr::new("t1"),
            state: StatePublic,
            pk_is_handle: true,
            columns: Some(vec![Arc::new(c_id.clone())]),
            ..Default::default()
        };
        let t2 = TableInfo {
            id: 10,
            dbid: 1,
            name: CIStr::new("t_part"),
            state: StatePublic,
            pk_is_handle: true,
            columns: Some(vec![Arc::new(c_id.clone())]),
            partition: Some(Box::new(PartitionInfo {
                enable: true,
                definitions: Some(vec![PartitionDefinition {
                    id: 101,
                    name: CIStr::new("p0"),
                    ..Default::default()
                }]),
                ..Default::default()
            })),
            ..Default::default()
        };
        let v1 = TableInfo {
            id: 20,
            dbid: 1,
            name: CIStr::new("v1"),
            state: StatePublic,
            columns: Some(vec![Arc::new(c_id)]),
            view: Some(Box::new(ViewInfo::default())),
            ..Default::default()
        };

        let mut db = DBInfo {
            id: 1,
            name: CIStr::new("test"),
            state: StatePublic,
            ..Default::default()
        };
        db.deprecated.tables = Some(vec![Arc::new(t1), Arc::new(t2), Arc::new(v1)]);

        let empty_db = DBInfo {
            id: 2,
            name: CIStr::new("empty_db"),
            state: StatePublic,
            ..Default::default()
        };

        let mut a_db = DBInfo {
            id: 3,
            name: CIStr::new("AlphaDB"),
            state: StatePublic,
            ..Default::default()
        };
        a_db.deprecated.tables = Some(vec![Arc::new(TableInfo {
            id: 30,
            dbid: 3,
            name: CIStr::new("ta"),
            state: StatePublic,
            pk_is_handle: true,
            columns: Some(vec![Arc::new(ColumnInfo {
                id: 1,
                name: CIStr::new("id"),
                offset: 0,
                field_type: new_field_type(mysql::TypeLonglong),
                state: StatePublic,
                ..Default::default()
            })]),
            ..Default::default()
        })]);

        let mut builder = new_builder(None, None, new_data());
        let _ = builder
            .init_with_db_infos(vec![db, empty_db, a_db], Vec::new(), Vec::new(), 77)
            .await;
        Arc::new(builder.build(u64::MAX).await)
    }

    #[tokio::test]
    async fn schema_db_table_and_schema_storage_handlers_match_go() {
        let is = build_test_is().await;
        let is_for_schema = Arc::clone(&is);
        let provider: InfoSchemaProvider = Arc::new(move || Arc::clone(&is_for_schema));

        let sh = new_schema_handler(Some(Arc::clone(&provider)));
        let dt = new_db_table_handler(Some(Arc::clone(&provider)));
        let ss = new_schema_storage_handler(Some(Arc::clone(&provider)), None);

        // 1. GET /schema -> JSON array of DBInfos
        let all = sh.serve_http(None, None, &req("/schema", None)).await;
        assert_eq!(all.status, 200);
        let all_v: serde_json::Value = serde_json::from_slice(&all.body).unwrap();
        assert!(
            all_v
                .as_array()
                .unwrap()
                .iter()
                .any(|d| d["db_name"]["L"] == "test")
        );

        // 2. GET /schema/test?id_name_only=true -> manualWriteJSONArray format (elements at col 0)
        let simple = sh
            .serve_http(
                Some("test"),
                None,
                &req("/schema/test", Some("id_name_only=true")),
            )
            .await;
        assert_eq!(simple.status, 200);
        assert!(
            simple.body_str().starts_with("[\n{\n \"id\":"),
            "manualWriteJSONArray must place object braces at column 0: {}",
            &simple.body_str()[..48.min(simple.body.len())]
        );
        let simple_v: serde_json::Value = serde_json::from_slice(&simple.body).unwrap();
        assert_eq!(simple_v.as_array().unwrap().len(), 3);

        // 3. GET /schema/empty_db -> "[]"
        let empty = sh
            .serve_http(Some("empty_db"), None, &req("/schema/empty_db", None))
            .await;
        assert_eq!(empty.status, 200);
        assert_eq!(empty.body_str(), "[]");

        // 4. GET /schema/nosuch -> 400 Unknown database
        let missing_db = sh
            .serve_http(Some("nosuch"), None, &req("/schema/nosuch", None))
            .await;
        assert_eq!(missing_db.status, 400);
        assert!(missing_db.body_str().contains("Unknown database 'nosuch'"));

        // 5. GET /schema?table_id=101 (partition ID lookup!) and ?table_ids=2,10 (lex key order `"10"` before `"2"`)
        let by_part = sh
            .serve_http(None, None, &req("/schema", Some("table_id=101")))
            .await;
        assert_eq!(by_part.status, 200);
        let by_part_v: serde_json::Value = serde_json::from_slice(&by_part.body).unwrap();
        assert_eq!(by_part_v["id"], 10);

        let by_ids = sh
            .serve_http(None, None, &req("/schema", Some("table_ids=2,10,9999")))
            .await;
        assert_eq!(by_ids.status, 200);
        let pos_10 = by_ids.body_str().find("\"10\":").unwrap();
        let pos_2 = by_ids.body_str().find("\"2\":").unwrap();
        assert!(
            pos_10 < pos_2,
            "Go json map[int64] sorts keys lexicographically"
        );

        let all_missing = sh
            .serve_http(None, None, &req("/schema", Some("table_ids=-1,9999")))
            .await;
        assert_eq!(all_missing.status, 400);
        assert_eq!(all_missing.body_str(), "All tables are not found");

        // 6. GET /db-table/{tableID}: table ID, partition ID, bad ID, missing ID
        let dt_ok = dt.serve_http("101").await;
        assert_eq!(dt_ok.status, 200);
        let dt_v: serde_json::Value = serde_json::from_slice(&dt_ok.body).unwrap();
        assert_eq!(dt_v["db_info"]["db_name"]["L"], "test");
        assert_eq!(dt_v["table_info"]["id"], 10);
        assert_eq!(dt_v["schema_version"], 77);

        let dt_bad = dt.serve_http("abc").await;
        assert_eq!(dt_bad.status, 400);
        assert_eq!(dt_bad.body_str(), "Wrong tableID: abc");

        let dt_miss = dt.serve_http("9999").await;
        assert_eq!(dt_miss.status, 400);
        assert!(
            dt_miss
                .body_str()
                .contains("Table which ID = 9999 does not exist.")
        );

        // 7. GET /schema_storage/{db} (array) vs /schema_storage/{db}/{table} (single object)
        let ss_db = ss.serve_http(Some("test"), None).await;
        assert_eq!(ss_db.status, 200);
        let ss_db_v: serde_json::Value = serde_json::from_slice(&ss_db.body).unwrap();
        assert_eq!(ss_db_v.as_array().unwrap().len(), 3);

        let ss_one = ss.serve_http(Some("test"), Some("v1")).await;
        assert_eq!(ss_one.status, 200);
        let ss_one_v: serde_json::Value = serde_json::from_slice(&ss_one.body).unwrap();
        assert!(ss_one_v.is_object());
        assert_eq!(ss_one_v["table_schema"], "test");
        assert_eq!(ss_one_v["table_name"], "v1");
        assert_eq!(ss_one_v["table_rows"], 0);

        // 8. B1: GET /schema_storage (no db) sorts schemas ascending by lowercase name (Go ListSchemas).
        let ss_all = ss.serve_http(None, None).await;
        assert_eq!(ss_all.status, 200);
        let ss_all_v: serde_json::Value = serde_json::from_slice(&ss_all.body).unwrap();
        let mut seen_schemas: Vec<String> = Vec::new();
        for row in ss_all_v.as_array().unwrap() {
            let s = row["table_schema"].as_str().unwrap().to_owned();
            if seen_schemas.last() != Some(&s) {
                seen_schemas.push(s);
            }
        }
        let lower_schemas: Vec<String> = seen_schemas
            .iter()
            .map(|s| s.to_ascii_lowercase())
            .collect();
        let mut sorted_lower = lower_schemas.clone();
        sorted_lower.sort();
        assert_eq!(
            lower_schemas, sorted_lower,
            "/schema_storage must emit schemas in ascending lowercase order: {seen_schemas:?}"
        );
        assert_eq!(seen_schemas.first().map(String::as_str), Some("AlphaDB"));
        assert_eq!(seen_schemas.last().map(String::as_str), Some("test"));

        // 9. B2: information_schema and metrics_schema virtual tables serialize `"index_info": null`.
        for (vdb, vtbl) in [
            ("information_schema", "tables"),
            ("metrics_schema", "tidb_query_duration"),
        ] {
            let vresp = sh
                .serve_http(
                    Some(vdb),
                    Some(vtbl),
                    &req(&format!("/schema/{vdb}/{vtbl}"), None),
                )
                .await;
            assert_eq!(vresp.status, 200, "{vdb}.{vtbl}: {}", vresp.body_str());
            let vv: serde_json::Value = serde_json::from_slice(&vresp.body).unwrap();
            assert!(
                vv["index_info"].is_null(),
                "{vdb}.{vtbl} must serialize index_info as null, got {}",
                vv["index_info"]
            );
        }

        // 10. Malformed sibling query param does not drop valid `table_id`.
        let partial_q = sh
            .serve_http(None, None, &req("/schema", Some("table_id=2&x=%zz")))
            .await;
        assert_eq!(partial_q.status, 200);
        let partial_v: serde_json::Value = serde_json::from_slice(&partial_q.body).unwrap();
        assert_eq!(partial_v["id"], 2);
    }
}
