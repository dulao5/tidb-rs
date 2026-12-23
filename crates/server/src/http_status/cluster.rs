//! go-file: pkg/server/handler/tikvhandler/tikv_handler.go
//! go-file: pkg/server/http_status.go
//!
//! Core & cluster status HTTP handlers: `/`, `/status`, `/info`, `/info/all`, `/labels`
//! (`pkg/server/http_status.go` and `pkg/server/handler/tikvhandler/tikv_handler.go`, block `D03.2`).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use serde::Serialize;
use tidb_domain::infosync::{ServerInfo, ServerVersionInfo};

use super::HttpStatusContext;
use super::util::{
    CONTENT_TYPE_HTML, CONTENT_TYPE_JSON, HttpRequest, HttpResponse, write_data, write_error,
};

/// Named routes listed in Go's `/` HTML index page (`pkg/server/http_status.go:213-303,457-475`),
/// in exact registration order.
const NAMED_ROUTES: &[(&str, &str)] = &[
    ("/status", "Status"),
    ("/metrics", "Metrics"),
    ("/stats/dump/{db}/{table}", "StatsDump"),
    ("/stats/dump/{db}/{table}/{snapshot}", "StatsHistoryDump"),
    ("/stats/priority-queue", "StatsPriorityQueue"),
    ("/plan_replayer/dump/{filename}", "PlanReplayerDump"),
    ("/extract_task/dump", "ExtractTaskDump"),
    ("/optimize_trace/dump/{filename}", "OptimizeTraceDump"),
    ("/settings", "Settings"),
    ("/schema", "Schema"),
    ("/schema_storage", "Schema Storage"),
    ("/ddl/history", "DDL_History"),
    ("/ddl/owner/resign", "DDL_Owner_Resign"),
    ("/labels", "Labels"),
    ("/info", "Info"),
    ("/info/all", "InfoALL"),
    ("/upgrade/{op}", "upgrade operations"),
    (
        "/ingest/max-batch-split-ranges",
        "IngestMaxBatchSplitRanges",
    ),
    (
        "/ingest/max-split-ranges-per-sec",
        "IngestMaxSplitRangesPerSec",
    ),
    ("/ingest/max-ingest-inflight", "IngestMaxInflight"),
    ("/ingest/max-ingest-per-sec", "IngestMaxPerSec"),
    ("/regions/meta", "RegionsMeta"),
    ("/regions/hot", "RegionHot"),
    ("/web/trace", "Trace Viewer"),
];

/// Renders Go's `/` status index HTML page (`pkg/server/http_status.go:457-475`).
///
/// Preserves Go's `<td></tr>` closing-tag quirk (`go-bug-kept`, `http_status.go:467,474`).
// glue: Go Server.startHTTPServer "/" index page
pub fn index_html() -> String {
    let mut out = String::from(
        "<html><head><title>TiDB Status and Metrics Report</title></head><body><h1>TiDB Status and Metrics Report</h1><table>",
    );
    for (path, name) in NAMED_ROUTES {
        out.push_str("<tr><td><a href='");
        out.push_str(path);
        out.push_str("'>");
        out.push_str(name);
        out.push_str("</a><td></tr>");
    }
    out.push_str("<tr><td><a href='/debug/pprof/'>Debug</a><td></tr>");
    out.push_str("</table></body></html>");
    out
}

/// Handles `GET /` (any method, matching Go `router.HandleFunc("/", ...)`).
// glue: Go "/" route handler
pub fn handle_index() -> HttpResponse {
    HttpResponse::with_text(200, CONTENT_TYPE_HTML, index_html())
}

/// Go `Server.handleStatus` (`pkg/server/http_status.go:585-611`).
///
/// Returns HTTP `500` with `application/json` and an empty body while unhealthy/shutting down;
/// otherwise compact JSON `{"connections":N,"version":"...","git_hash":"...","status":{"init_stats_percentage":P}}`.
// go: Server.handleStatus L1
pub fn handle_status(ctx: &HttpStatusContext) -> HttpResponse {
    if !ctx.is_healthy() {
        return HttpResponse::with_text(500, CONTENT_TYPE_JSON, String::new());
    }
    let init_stats_pct =
        tidb_statistics::handle::bootstrap::load_init_stats_percentage().min(100.0);
    let connections = tidb_metrics::connections().max(0);
    let mut version_json = String::new();
    tidb_base::gostd::json::append_string(&mut version_json, &ctx.version);
    let mut git_hash_json = String::new();
    tidb_base::gostd::json::append_string(&mut git_hash_json, &ctx.git_hash);
    let pct_json = tidb_base::gostd::json::format_float(init_stats_pct);
    let body = format!(
        r#"{{"connections":{connections},"version":{version_json},"git_hash":{git_hash_json},"status":{{"init_stats_percentage":{pct_json}}}}}"#
    );
    HttpResponse::with_text(200, CONTENT_TYPE_JSON, body)
}

/// JSON payload for `/info` matching Go `tikvhandler.ServerInfo`
/// (`pkg/server/handler/tikvhandler/tikv_handler.go:1713-1718`).
#[derive(Serialize)]
struct HttpServerInfo {
    is_owner: bool,
    max_procs: usize,
    gogc: i32,
    #[serde(flatten)]
    server_info: ServerInfo,
}

/// Handler for `/info` (`pkg/server/handler/tikvhandler/tikv_handler.go:1713-1739`).
#[derive(Clone, Default)]
pub struct ServerInfoHandler;

/// Go `NewServerInfoHandler` (`pkg/server/handler/tikvhandler/tikv_handler.go`).
// go: NewServerInfoHandler L1
pub fn new_server_info_handler() -> ServerInfoHandler {
    ServerInfoHandler
}

impl ServerInfoHandler {
    /// Go `ServerInfoHandler.ServeHTTP` (`pkg/server/handler/tikvhandler/tikv_handler.go:1721-1739`).
    // go: ServerInfoHandler.ServeHTTP L2 (is_owner=false, gogc=0 on read-only tidb-rs node)
    pub fn serve_http(&self, ctx: &HttpStatusContext) -> HttpResponse {
        let server_info = match ctx.info_syncer.as_ref() {
            Some(syncer) => {
                let mut info = (*syncer.get_local_server_info()).clone();
                info.server_id = info.current_server_id();
                info
            }
            None => match tidb_domain::infosync::get_server_info_global() {
                Ok(info) => {
                    let mut cloned = (*info).clone();
                    cloned.server_id = cloned.current_server_id();
                    cloned
                }
                Err(err) => {
                    let err_str = err.to_string();
                    tidb_base::log_error!("failed to get server info", "error" => err_str.as_str());
                    return write_error(&err_str);
                }
            },
        };
        let payload = HttpServerInfo {
            // Read-only tidb-rs nodes never hold the DDL owner role.
            is_owner: false,
            max_procs: ctx.max_procs(),
            // tidb-rs has no Go GC; fixed 0 (documented in docs/compatibility.md).
            gogc: 0,
            server_info,
        };
        write_data(&payload)
    }
}

/// JSON payload for `/info/all` matching Go `tikvhandler.ClusterServerInfo`
/// (`pkg/server/handler/tikvhandler/tikv_handler.go:1742-1748`).
#[derive(Serialize)]
struct ClusterServerInfo {
    #[serde(skip_serializing_if = "is_zero_usize")]
    servers_num: usize,
    owner_id: String,
    #[serde(skip_serializing_if = "is_false")]
    is_all_server_version_consistent: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    all_servers_diff_versions: Vec<ServerVersionInfo>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    all_servers_info: BTreeMap<String, ServerInfo>,
}

fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

fn is_false(v: &bool) -> bool {
    !*v
}

/// Handler for `/info/all` (`pkg/server/handler/tikvhandler/tikv_handler.go:1742-1794`).
#[derive(Clone, Default)]
pub struct AllServerInfoHandler;

/// Go `NewAllServerInfoHandler` (`pkg/server/handler/tikvhandler/tikv_handler.go`).
// go: NewAllServerInfoHandler L1
pub fn new_all_server_info_handler() -> AllServerInfoHandler {
    AllServerInfoHandler
}

impl AllServerInfoHandler {
    /// Go `AllServerInfoHandler.ServeHTTP` (`pkg/server/handler/tikvhandler/tikv_handler.go:1751-1794`).
    // go: AllServerInfoHandler.ServeHTTP L1
    pub async fn serve_http(&self, ctx: &HttpStatusContext) -> HttpResponse {
        let Some(syncer) = ctx.info_syncer.as_ref() else {
            return write_error("ddl server information not found");
        };
        let all_servers_map = match syncer.get_all_server_info().await {
            Ok(m) => m,
            Err(err) => {
                let err_str = err.to_string();
                tidb_base::log_error!("failed to get all server info", "error" => err_str.as_str());
                return write_error("ddl server information not found");
            }
        };
        let owner_id = match syncer.get_ddl_owner_id().await {
            Ok(id) => id,
            Err(err) => {
                let err_str = err.to_string();
                tidb_base::log_error!("failed to get owner id", "error" => err_str.as_str());
                return write_error("ddl server information not found");
            }
        };

        let all_servers_info: BTreeMap<String, ServerInfo> = all_servers_map.into_iter().collect();
        let mut seen_versions: BTreeSet<(String, String)> = BTreeSet::new();
        let mut all_versions: Vec<ServerVersionInfo> = Vec::new();
        for info in all_servers_info.values() {
            let key = (info.version.clone(), info.git_hash.clone());
            if seen_versions.insert(key) {
                all_versions.push(ServerVersionInfo {
                    version: info.version.clone(),
                    git_hash: info.git_hash.clone(),
                });
            }
        }
        let is_consistent = all_versions.len() == 1;
        let diff_versions = if is_consistent {
            Vec::new()
        } else {
            all_versions
        };
        let cluster_info = ClusterServerInfo {
            servers_num: all_servers_info.len(),
            owner_id,
            is_all_server_version_consistent: is_consistent,
            all_servers_diff_versions: diff_versions,
            all_servers_info,
        };
        write_data(&cluster_info)
    }
}

/// Handler for `POST /labels` (`pkg/server/handler/tikvhandler/tikv_handler.go:1988-2022`).
#[derive(Clone, Default)]
pub struct LabelHandler;

impl LabelHandler {
    /// Go `LabelHandler.ServeHTTP` (`pkg/server/handler/tikvhandler/tikv_handler.go:1988-2022`).
    ///
    /// Merges the posted JSON `map[string]string` into global config labels while enforcing
    /// `"role": "read-only"`, calls `label_updater` or `InfoSyncer::update_server_label`, and
    /// responds with Go 1-space-indented JSON.
    // go: LabelHandler.ServeHTTP L2 (enforces mandatory role=read-only label)
    pub async fn serve_http(&self, req: &HttpRequest<'_>, ctx: &HttpStatusContext) -> HttpResponse {
        if req.method != "POST" {
            return write_error("This api only support POST method");
        }

        // Match Go `json.NewDecoder.Decode(&labels)`: JSON `null` leaves the map empty and returns 200.
        let posted: BTreeMap<String, String> =
            match serde_json::from_slice::<Option<BTreeMap<String, String>>>(req.body) {
                Ok(m) => m.unwrap_or_default(),
                Err(e) => return write_error(&e.to_string()),
            };

        if !posted.is_empty() {
            let old_labels = tidb_base::config::get_global_config()
                .labels
                .clone()
                .unwrap_or_default();
            let mut merged = old_labels.clone();
            for (k, v) in posted {
                if k != tidb_domain::infosync::READ_ONLY_LABEL_KEY {
                    merged.insert(k, v);
                }
            }
            tidb_domain::infosync::enforce_read_only_label(&mut merged);

            let update_res: Result<(), String> = if let Some(updater) = &ctx.label_updater {
                match tokio::time::timeout(Duration::from_secs(10), updater(merged.clone())).await {
                    Ok(res) => res,
                    Err(_) => Err("context deadline exceeded".to_owned()),
                }
            } else {
                match tokio::time::timeout(
                    Duration::from_secs(10),
                    tidb_domain::infosync::update_server_label(&merged),
                )
                .await
                {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(e)) => Err(e.to_string()),
                    Err(_) => Err("context deadline exceeded".to_owned()),
                }
            };
            if let Err(err_str) = update_res {
                // Match Go tikv_handler.go:2013: log the previous `cfg.Labels` before overwriting.
                let old_labels_json = serde_json::to_string(&old_labels).unwrap_or_default();
                tidb_base::log_error!(
                    "update etcd labels failed",
                    "labels" => old_labels_json.as_str(),
                    "error" => err_str.as_str(),
                );
            }
            let labels_for_cfg = merged.clone();
            let has_zone = labels_for_cfg.get("zone").is_some_and(|v| !v.is_empty());
            tidb_base::config::update_global_config(|c| c.labels = Some(labels_for_cfg));
            tidb_sessionctx::variable::session_methods::set_enable_adaptive_replica_read(has_zone);
            let labels_json = serde_json::to_string(&merged).unwrap_or_default();
            tidb_base::log_info!("update server labels", "labels" => labels_json.as_str());
        }

        let mut current = tidb_base::config::get_global_config()
            .labels
            .clone()
            .unwrap_or_default();
        tidb_domain::infosync::enforce_read_only_label(&mut current);
        write_data(&current)
    }
}
