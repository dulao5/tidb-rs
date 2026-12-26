//! go-file: pkg/server/http_handler.go
//! go-file: pkg/server/http_status.go
//!
//! HTTP status-port API in `tidb-server` (block `D03.2`, `specs/D03.2-http-status/spec.md`).
//!
//! Keeps `crates/server-bin/src/status.rs` as a thin TCP/TLS/cmux/HTTP adapter while hosting the
//! HTTP routing, CORS middleware, uniform read-only fence, and status-port handlers in `tidb-server`.

pub mod cluster;
pub mod cors;
pub mod ddl_history;
pub mod fence;
pub mod metrics_profile;
pub mod mvcc;
pub mod optimize_trace;
pub mod pprof_http;
pub mod regions;
pub mod schema;
pub mod settings;
pub mod stats;
pub mod tikv_tool;
pub mod upgrade;
pub mod util;
pub mod value;

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use serde::Serialize;
use tidb_base::Error;
use tidb_base::config::{self, Config};
use tidb_domain::{InfoSyncer, UpgradeGuard};

use crate::shadow_compare::{
    DEFAULT_SHADOW_MISMATCH_QUERY_LIMIT, ShadowCompareRecord, ShadowMismatchBuffer,
};

pub use self::metrics_profile::MetricsProfileSessionFactory;
pub use self::optimize_trace::{OptimizeTraceConfig, OptimizeTraceForwardFn};
pub use self::pprof_http::{HeapProfileOutcome, HeapProfilerFn};
pub use self::util::{HttpRequest, HttpResponse};

/// Async callback invoked by `POST /labels` to publish updated labels to etcd.
pub type LabelUpdater = Arc<
    dyn Fn(BTreeMap<String, String>) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>>
        + Send
        + Sync,
>;

/// Callback serving the `tidb-rs` `--route-trace` extension (`GET /debug/route?conn=<id>`).
pub type RouteTraceFn = Arc<dyn Fn(Option<&str>) -> HttpResponse + Send + Sync>;

/// Shared runtime state passed into the `tidb-server` HTTP status router.
#[derive(Clone)]
pub struct HttpStatusContext {
    /// MySQL server version string (Go: `mysql.ServerVersion`).
    pub version: String,
    /// Git commit hash (Go: `versioninfo.TiDBGitHash`).
    pub git_hash: String,
    /// Shared health flag (`false` during graceful shutdown causes `/status` and `/health` to return 500).
    pub health: Arc<AtomicBool>,
    /// Shared rolling-upgrade guard checked by `/status` and `/health`.
    pub upgrade_guard: Option<Arc<UpgradeGuard>>,
    /// Live `InfoSyncer` used by `/info`, `/info/all`, `/upgrade/show`, and `/optimize_trace/dump`.
    pub info_syncer: Option<Arc<InfoSyncer>>,
    /// Optional etcd label updater invoked by `POST /labels`.
    pub label_updater: Option<LabelUpdater>,
    /// Optional bounded shadow-read mismatch ring buffer (`GET /shadow/mismatches`).
    pub shadow_mismatches: Option<Arc<ShadowMismatchBuffer>>,
    /// Configuration for `GET /optimize_trace/dump/{filename}`.
    pub optimize_trace: OptimizeTraceConfig,
    /// Optional handler for the `tidb-rs` `/debug/route` extension.
    pub route_trace: Option<RouteTraceFn>,
    /// Optional jemalloc heap profiler callback for `GET /debug/pprof/heap` (`D03.2` S4a).
    pub heap_profiler: Option<HeapProfilerFn>,
    /// Optional `max_procs` override for `/info` (defaults to `std::thread::available_parallelism`).
    pub max_procs_override: Option<usize>,
    /// Underlying KV storage handle used by `Server.NewTikvHandlerTool` & status-port handlers (D03.2).
    pub storage: Option<Arc<dyn tidb_kv::kv::Storage>>,
    /// Live `InfoSchemaV2` provider used by `Server.NewTikvHandlerTool` & status-port handlers (D03.2).
    pub info_schema_fn: Option<crate::coprocessor::InfoSchemaProvider>,
    /// Live `StatsHandle` used by `/schema_storage*` (D03.2 S1b+).
    pub stats_handle: Option<Arc<tidb_statistics::handle::Handle>>,
    /// Live `Domain` handle used by `/stats/dump/*` and other domain-backed status handlers (D03.2 S3).
    pub domain: Option<Arc<tidb_domain::Domain>>,
    /// Optional internal-session SQL factory for `GET /metrics/profile` (D03.2 S4b).
    pub metrics_profile_factory: Option<MetricsProfileSessionFactory>,
}

impl HttpStatusContext {
    /// Go `Server.NewTikvHandlerTool` (`pkg/server/http_handler.go`): builds a
    /// [`tikv_tool::TikvHandlerTool`] bound to this server's storage and live schema provider.
    // go: Server.NewTikvHandlerTool L2 (returns Option when status server runs without KV storage)
    pub fn new_tikv_handler_tool(&self) -> Option<tikv_tool::TikvHandlerTool> {
        self.storage
            .as_ref()
            .map(|s| tikv_tool::new_tikv_handler_tool(Arc::clone(s), self.info_schema_fn.clone()))
    }
    /// Returns `true` when the node is serving requests (not shutting down and not refusing
    /// requests under rolling-upgrade schema incompatibility).
    // glue: shared node health check for /status and /health
    pub fn is_healthy(&self) -> bool {
        self.health.load(Ordering::SeqCst)
            && self.upgrade_guard.as_ref().is_none_or(|g| !g.is_refused())
    }

    /// Returns the reported `max_procs` for `/info`.
    // glue: Go runtime.GOMAXPROCS(0) equivalent for /info
    pub fn max_procs(&self) -> usize {
        self.max_procs_override.unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(usize::from)
                .unwrap_or(1)
        })
    }
}

/// Dispatches an HTTP status-port request and wraps the response with Go-compatible CORS headers
/// when `config.cors` is configured (`pkg/server/http_status.go:210-496`).
// go: Server.startHTTPServer L2 (HTTP route table dispatch; listener/cmux lives in tidb-server-bin)
pub async fn dispatch(req: &HttpRequest<'_>, ctx: &HttpStatusContext) -> HttpResponse {
    let mut resp = dispatch_inner(req, ctx).await;
    let cfg = config::get_global_config();
    cors::new_cors_handler(&cfg).apply(&mut resp);
    resp
}

async fn dispatch_inner(req: &HttpRequest<'_>, ctx: &HttpStatusContext) -> HttpResponse {
    // 0. Canonicalize non-clean paths with 301 Moved Permanently (matching Go http.ServeMux /
    // gorilla/mux) before fence/route dispatch so probes using `//status`, `/./status`, etc.
    // receive the exact Go redirect.
    if let Some(redirect) = util::canonical_path_redirect(req.method, req.path, req.query) {
        return redirect;
    }

    let path = req.path;

    // 1. Uniform read-only fence for all 16 write/DDL/scheduling/ingest/TiFlash/test/Go-debug groups.
    if fence::is_fenced_path(path) {
        return fence::read_only_fence_response();
    }

    // 2. Exact-path routes.
    match (req.method, path) {
        (_, "/") => return cluster::handle_index(),
        ("GET", "/health") => {
            return if ctx.is_healthy() {
                HttpResponse::empty(200)
            } else {
                HttpResponse::empty(500)
            };
        }
        (_, "/metrics") => {
            return HttpResponse::with_text(
                200,
                tidb_metrics::encode::CONTENT_TYPE,
                tidb_metrics::gather_text(),
            );
        }
        (_, "/metrics/profile") => {
            return match ctx.metrics_profile_factory.clone() {
                Some(factory) => {
                    metrics_profile::new_profile_handler(factory)
                        .serve_http(req)
                        .await
                }
                None => util::write_error("metrics profile session factory is not configured"),
            };
        }
        (_, "/status") => return cluster::handle_status(ctx),
        (_, "/config") => {
            return match global_config_json() {
                // Match Go `fn.Wrap` (`pkg/server/http_status.go:246-248`, `json.NewEncoder.Encode`):
                // `application/json; charset=utf-8` with trailing newline.
                Ok(mut body) => {
                    body.push('\n');
                    HttpResponse::with_text(200, "application/json; charset=utf-8", body)
                }
                Err(err) => HttpResponse::with_text(500, util::CONTENT_TYPE_TEXT, err.to_string()),
            };
        }
        (_, "/info") => return cluster::new_server_info_handler().serve_http(ctx),
        (_, "/info/all") => return cluster::new_all_server_info_handler().serve_http(ctx).await,
        (_, "/labels") => return cluster::LabelHandler.serve_http(req, ctx).await,
        (_, "/settings") => return settings::new_settings_handler().serve_http(req),
        (_, "/schema") => {
            return schema::new_schema_handler(ctx.info_schema_fn.clone())
                .serve_http(None, None, req)
                .await;
        }
        (_, "/schema_storage") => {
            return schema::new_schema_storage_handler(
                ctx.info_schema_fn.clone(),
                ctx.stats_handle.clone(),
            )
            .serve_http(None, None)
            .await;
        }
        (_, "/ddl/history") => {
            return ddl_history::new_ddl_history_job_handler(ctx.storage.clone())
                .serve_http(req)
                .await;
        }
        (_, "/debug/route") => {
            if let Some(cb) = ctx.route_trace.as_ref() {
                return cb(req.query);
            }
            return HttpResponse::with_text(
                404,
                util::CONTENT_TYPE_TEXT,
                "route trace off (start with --route-trace)\n",
            );
        }
        ("GET", "/shadow/mismatches") if ctx.shadow_mismatches.is_some() => {
            return HttpResponse::with_text(
                200,
                util::CONTENT_TYPE_JSON,
                shadow_mismatches_json(ctx.shadow_mismatches.as_deref(), req.query),
            );
        }
        _ => {}
    }

    // 3. Parameterized routes in S1a.
    if let Some(op) = path.strip_prefix("/upgrade/")
        && !op.is_empty()
        && !op.contains('/')
    {
        return upgrade::new_cluster_upgrade_handler()
            .serve_http(op, req, ctx)
            .await;
    }

    if let Some(raw_name) = path.strip_prefix("/optimize_trace/dump/")
        && !raw_name.is_empty()
        && !raw_name.contains('/')
        && util::percent_decode_path_segment(raw_name).is_none_or(|d| !d.contains('/'))
    {
        return new_optimize_trace_handler_for_server(ctx)
            .serve_http(raw_name, req)
            .await;
    }

    // Decode the request path once (matching Go `net/http` populating `r.URL.Path` before
    // `gorilla/mux` routes against it). Non-clean decoded paths (e.g. `..%2F`) were already
    // redirected in step 1 above.
    let decoded_path = util::percent_decode_path_segment(path);

    // 3b. Parameterized routes in S2a & S2b under `/tables/...`.
    if let Some(decoded) = decoded_path.as_deref()
        && let Some(rest) = decoded.strip_prefix("/tables/")
    {
        let parts: Vec<&str> = rest.split('/').collect();
        if parts.len() == 4 && parts.iter().all(|p| !p.is_empty()) {
            return value::handle_value(parts[0], parts[1], parts[2], parts[3], req.query);
        } else if parts.len() == 3 && parts.iter().all(|p| !p.is_empty()) {
            let op = match parts[2] {
                regions::OP_TABLE_REGIONS => Some(regions::OP_TABLE_REGIONS),
                regions::OP_TABLE_RANGES => Some(regions::OP_TABLE_RANGES),
                regions::OP_TABLE_DISK_USAGE => Some(regions::OP_TABLE_DISK_USAGE),
                _ => None,
            };
            if let Some(op) = op {
                return match ctx.new_tikv_handler_tool() {
                    Some(tool) => {
                        regions::new_table_handler(tool, op)
                            .serve_http(parts[0], parts[1])
                            .await
                    }
                    None => util::write_error("storage is not available"),
                };
            }
        }
    }

    // 3c. Parameterized routes in S2b under `/regions/...`.
    if let Some(decoded) = decoded_path.as_deref()
        && let Some(seg) = decoded.strip_prefix("/regions/")
        && !seg.is_empty()
        && !seg.contains('/')
    {
        let route = match seg {
            "meta" => regions::RegionRoute::Meta,
            "hot" => regions::RegionRoute::Hot,
            id => regions::RegionRoute::ById(id),
        };
        return match ctx.new_tikv_handler_tool() {
            Some(tool) => regions::new_region_handler(tool).serve_http(route).await,
            None => util::write_error("storage is not available"),
        };
    }

    // 3d. Parameterized routes in S2b under `/mvcc/...`.
    if let Some(decoded) = decoded_path.as_deref()
        && let Some(rest) = decoded.strip_prefix("/mvcc/")
    {
        let parts: Vec<&str> = rest.split('/').collect();
        if parts.iter().all(|p| !p.is_empty()) {
            let matched = match (parts[0], parts.len()) {
                ("hex", 2) => Some((
                    mvcc::OP_MVCC_GET_BY_HEX,
                    mvcc::MvccParams::Hex { hex_key: parts[1] },
                )),
                ("txn", 4) => Some((
                    mvcc::OP_MVCC_GET_BY_TXN,
                    mvcc::MvccParams::Txn {
                        start_ts: parts[1],
                        db: parts[2],
                        table: parts[3],
                    },
                )),
                ("key", 3) => Some((
                    mvcc::OP_MVCC_GET_BY_KEY,
                    mvcc::MvccParams::Key {
                        db: parts[1],
                        table: parts[2],
                        handle: None,
                    },
                )),
                ("key", 4) => Some((
                    mvcc::OP_MVCC_GET_BY_KEY,
                    mvcc::MvccParams::Key {
                        db: parts[1],
                        table: parts[2],
                        handle: Some(parts[3]),
                    },
                )),
                ("index", 4) => Some((
                    mvcc::OP_MVCC_GET_BY_IDX,
                    mvcc::MvccParams::Idx {
                        db: parts[1],
                        table: parts[2],
                        index: parts[3],
                        handle: None,
                    },
                )),
                ("index", 5) => Some((
                    mvcc::OP_MVCC_GET_BY_IDX,
                    mvcc::MvccParams::Idx {
                        db: parts[1],
                        table: parts[2],
                        index: parts[3],
                        handle: Some(parts[4]),
                    },
                )),
                _ => None,
            };
            if let Some((op, params)) = matched {
                return match ctx.new_tikv_handler_tool() {
                    Some(tool) => {
                        mvcc::new_mvcc_txn_handler(tool, op)
                            .serve_http(params, req.query)
                            .await
                    }
                    None => util::write_error("storage is not available"),
                };
            }
        }
    }

    // 3c. Parameterized routes in S1b (`/schema/{db}[/{table}]`, `/schema_storage/{db}[/{table}]`, `/db-table/{tableID}`).
    if let Some(decoded) = decoded_path.as_deref()
        && let Some(rest) = decoded.strip_prefix("/schema/")
    {
        let parts: Vec<&str> = rest.split('/').collect();
        if (parts.len() == 1 || parts.len() == 2) && parts.iter().all(|p| !p.is_empty()) {
            let db = parts[0];
            let tbl = parts.get(1).copied();
            return schema::new_schema_handler(ctx.info_schema_fn.clone())
                .serve_http(Some(db), tbl, req)
                .await;
        }
    }

    if let Some(decoded) = decoded_path.as_deref()
        && let Some(rest) = decoded.strip_prefix("/schema_storage/")
    {
        let parts: Vec<&str> = rest.split('/').collect();
        if (parts.len() == 1 || parts.len() == 2) && parts.iter().all(|p| !p.is_empty()) {
            let db = parts[0];
            let tbl = parts.get(1).copied();
            return schema::new_schema_storage_handler(
                ctx.info_schema_fn.clone(),
                ctx.stats_handle.clone(),
            )
            .serve_http(Some(db), tbl)
            .await;
        }
    }

    if let Some(decoded) = decoded_path.as_deref()
        && let Some(tid) = decoded.strip_prefix("/db-table/")
        && !tid.is_empty()
        && !tid.contains('/')
    {
        return schema::new_db_table_handler(ctx.info_schema_fn.clone())
            .serve_http(tid)
            .await;
    }

    if let Some(subpath) = path.strip_prefix("/debug/pprof/") {
        return pprof_http::handle_pprof(subpath, req, ctx).await;
    }

    if let Some(decoded) = decoded_path.as_deref()
        && let Some(rest) = decoded.strip_prefix("/stats/dump/")
    {
        let mut parts = rest.split('/');
        match (parts.next(), parts.next(), parts.next(), parts.next()) {
            (Some(db), Some(tbl), None, None) if !db.is_empty() && !tbl.is_empty() => {
                return match new_stats_handler_for_server(ctx) {
                    Some(h) => h.serve_http(db, tbl, req).await,
                    None => {
                        let mut resp = util::write_error("domain is not initialized");
                        resp.set_header(util::HEADER_CONTENT_TYPE, util::CONTENT_TYPE_JSON);
                        resp
                    }
                };
            }
            (Some(db), Some(tbl), Some(snap), None)
                if !db.is_empty() && !tbl.is_empty() && !snap.is_empty() =>
            {
                return match new_stats_history_handler_for_server(ctx) {
                    Some(h) => h.serve_http(db, tbl, snap).await,
                    None => {
                        let mut resp = util::write_error("domain is not initialized");
                        resp.set_header(util::HEADER_CONTENT_TYPE, util::CONTENT_TYPE_JSON);
                        resp
                    }
                };
            }
            _ => {}
        }
    }

    // 4. Unmatched path -> Go http.NotFound ("404 page not found\n", X-Content-Type-Options: nosniff).
    let mut not_found =
        HttpResponse::with_text(404, util::CONTENT_TYPE_TEXT, "404 page not found\n");
    not_found.set_header("X-Content-Type-Options", "nosniff");
    not_found
}

/// Go `Server.newOptimizeTraceHandler` (`pkg/server/http_handler.go`).
// go: Server.newOptimizeTraceHandler L1
fn new_optimize_trace_handler_for_server(
    ctx: &HttpStatusContext,
) -> optimize_trace::OptimizeTraceHandler {
    optimize_trace::new_optimize_trace_handler(ctx.optimize_trace.clone())
}

/// Go `Server.newStatsHandler` (`pkg/server/http_status.go:613-623`).
// go: pkg/server/http_status.go Server.newStatsHandler L2 (reads Domain from HttpStatusContext instead of TiDBDriver)
fn new_stats_handler_for_server(ctx: &HttpStatusContext) -> Option<stats::StatsHandler> {
    ctx.domain.clone().map(stats::new_stats_handler)
}

/// Go `Server.newStatsHistoryHandler` (`pkg/server/http_status.go:626-636`).
// go: pkg/server/http_status.go Server.newStatsHistoryHandler L2 (reads Domain from HttpStatusContext instead of TiDBDriver)
fn new_stats_history_handler_for_server(
    ctx: &HttpStatusContext,
) -> Option<stats::StatsHistoryHandler> {
    ctx.domain.clone().map(stats::new_stats_history_handler)
}

/// Returns a sanitized copy of `cfg` suitable for exposure via `GET /config` and `GET /settings`.
///
/// Retains non-sensitive configuration fields (including `security.session-token-signing-cert`,
/// which TiProxy reads to determine whether session-token redirection is enabled) while clearing
/// private-key paths (`security.ssl-key`, `security.cluster-ssl-key`, and
/// `security.session-token-signing-key`; `Config.tikv_client` is `TikvTiKVClient` and carries no
/// `security` sub-struct). Intentional divergence from Go `pkg/server/http_status.go:246-248`
/// and `tikv_handler.go:578` (which emit those three key-path strings verbatim); documented in
/// `docs/compatibility.md`.
// glue: sanitized config projection for GET /config and GET /settings
pub fn sanitize_config_for_http(cfg: &Config) -> Config {
    let mut sanitized = cfg.clone();
    sanitized.security.ssl_key.clear();
    sanitized.security.cluster_ssl_key.clear();
    sanitized.security.session_token_signing_key.clear();
    sanitized
}

/// Serializes `cfg` as a sanitized Go-compatible compact JSON object for `GET /config`.
// glue: GET /config JSON body serializer
pub fn config_json(cfg: &Config) -> Result<String, Error> {
    let sanitized = sanitize_config_for_http(cfg);
    config::marshal_json(&sanitized)
}

/// Serializes the current global [`Config`] as a sanitized compact JSON object for `GET /config`.
// glue: GET /config global handler helper
pub fn global_config_json() -> Result<String, Error> {
    let cfg = config::get_global_config();
    config_json(&cfg)
}

#[derive(Serialize)]
struct ShadowMismatchesResponse {
    count: usize,
    capacity: usize,
    records: Vec<ShadowCompareRecord>,
}

/// Parses the optional `limit=<n>` query parameter for `GET /shadow/mismatches`, defaulting to
/// [`DEFAULT_SHADOW_MISMATCH_QUERY_LIMIT`] (`100`) and clamping to `1..=10_000`.
// glue: GET /shadow/mismatches query limit parser
pub fn parse_shadow_mismatches_limit(query: Option<&str>) -> usize {
    let parsed = query.and_then(|q| {
        q.split('&').find_map(|pair| {
            let (k, v) = pair.split_once('=')?;
            if k == "limit" {
                v.parse::<usize>().ok()
            } else {
                None
            }
        })
    });
    parsed
        .unwrap_or(DEFAULT_SHADOW_MISMATCH_QUERY_LIMIT)
        .clamp(1, 10_000)
}

/// Serializes recent redacted shadow mismatch records for `GET /shadow/mismatches?limit=N`
/// (`specs/tiproxy-shadow-reads/brief.md` §3.3.4 #2).
// glue: GET /shadow/mismatches JSON handler helper
pub fn shadow_mismatches_json(buf: Option<&ShadowMismatchBuffer>, query: Option<&str>) -> String {
    let limit = parse_shadow_mismatches_limit(query);
    let resp = match buf {
        Some(b) => {
            let records = b.snapshot(limit);
            ShadowMismatchesResponse {
                count: records.len(),
                capacity: b.capacity(),
                records,
            }
        }
        None => ShadowMismatchesResponse {
            count: 0,
            capacity: 0,
            records: Vec::new(),
        },
    };
    serde_json::to_string(&resp)
        .unwrap_or_else(|_| r#"{"count":0,"capacity":0,"records":[]}"#.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use std::time::Duration;
    use tidb_domain::infosync::{
        DDL_OWNER_KEY, EtcdBackend, EtcdKv, EtcdSession, GLOBAL_SERVER_STATE_KEY, ServerInfo,
    };
    use tokio::sync::mpsc;

    static GLOBAL_CFG_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[derive(Default)]
    struct TestEtcd {
        kvs: Mutex<BTreeMap<String, Vec<u8>>>,
    }

    impl TestEtcd {
        fn insert(&self, key: &str, value: impl Into<Vec<u8>>) {
            self.kvs
                .lock()
                .unwrap()
                .insert(key.to_owned(), value.into());
        }
    }

    impl EtcdBackend for TestEtcd {
        fn endpoints(&self) -> Vec<String> {
            vec!["127.0.0.1:2379".to_owned()]
        }

        fn get(
            &self,
            key: &str,
            prefix: bool,
            _first_create: bool,
            _timeout: Duration,
        ) -> Pin<Box<dyn Future<Output = Result<Vec<EtcdKv>, Error>> + Send + '_>> {
            let key = key.to_owned();
            Box::pin(async move {
                let map = self.kvs.lock().unwrap();
                let mut out = Vec::new();
                for (k, v) in map.iter() {
                    if (prefix && k.starts_with(&key)) || (!prefix && k == &key) {
                        out.push(EtcdKv {
                            key: k.as_bytes().to_vec(),
                            value: v.clone(),
                        });
                    }
                }
                Ok(out)
            })
        }

        fn put(
            &self,
            key: &str,
            value: &str,
            _lease: Option<i64>,
            _timeout: Duration,
        ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + '_>> {
            self.insert(key, value.as_bytes().to_vec());
            Box::pin(async { Ok(()) })
        }

        fn put_mono_once(
            &self,
            key: &str,
            value: &str,
            _lease: Option<i64>,
            _timeout: Duration,
        ) -> Pin<Box<dyn Future<Output = Result<bool, Error>> + Send + '_>> {
            self.insert(key, value.as_bytes().to_vec());
            Box::pin(async { Ok(true) })
        }

        fn delete(
            &self,
            key: &str,
            _timeout: Duration,
        ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + '_>> {
            self.kvs.lock().unwrap().remove(key);
            Box::pin(async { Ok(()) })
        }

        fn new_session(
            &self,
            _ttl_secs: i64,
        ) -> Pin<Box<dyn Future<Output = Result<EtcdSession, Error>> + Send + '_>> {
            Box::pin(async { Err(tidb_base::errors::new("not implemented")) })
        }

        fn revoke_lease(
            &self,
            _lease_id: i64,
            _timeout: Duration,
        ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + '_>> {
            Box::pin(async { Ok(()) })
        }

        fn watch_key(
            &self,
            _key: &str,
        ) -> Pin<Box<dyn Future<Output = Result<mpsc::Receiver<()>, Error>> + Send + '_>> {
            Box::pin(async {
                let (_tx, rx) = mpsc::channel(1);
                Ok(rx)
            })
        }

        fn watch_prefix(
            &self,
            _prefix: &str,
        ) -> Pin<Box<dyn Future<Output = Result<mpsc::Receiver<()>, Error>> + Send + '_>> {
            Box::pin(async {
                let (_tx, rx) = mpsc::channel(1);
                Ok(rx)
            })
        }
    }

    fn make_ctx(info_syncer: Option<Arc<InfoSyncer>>) -> HttpStatusContext {
        HttpStatusContext {
            version: "8.0.11-TiDB-v8.5.8+tidb-rs.test".to_owned(),
            git_hash: "deadbeef".to_owned(),
            health: Arc::new(AtomicBool::new(true)),
            upgrade_guard: None,
            info_syncer: info_syncer.clone(),
            label_updater: None,
            shadow_mismatches: None,
            optimize_trace: OptimizeTraceConfig {
                info_syncer,
                ..Default::default()
            },
            route_trace: None,
            heap_profiler: None,
            max_procs_override: Some(8),
            storage: None,
            info_schema_fn: None,
            stats_handle: None,
            domain: None,
            metrics_profile_factory: None,
        }
    }

    #[test]
    fn config_json_exposes_signing_cert_and_redacts_private_key_paths() {
        let mut cfg = Config::default();
        cfg.security.session_token_signing_cert = "/etc/tidb/session-cert.pem".to_owned();
        cfg.security.session_token_signing_key = "/etc/tidb/session-key.pem".to_owned();
        cfg.security.ssl_key = "/etc/tidb/server-key.pem".to_owned();
        cfg.security.cluster_ssl_key = "/etc/tidb/cluster-key.pem".to_owned();

        let body = config_json(&cfg).expect("config_json should serialize");
        let parsed: serde_json::Value =
            serde_json::from_str(&body).expect("GET /config output must be valid JSON");

        assert_eq!(
            parsed["security"]["session-token-signing-cert"],
            "/etc/tidb/session-cert.pem"
        );
        assert_eq!(parsed["security"]["session-token-signing-key"], "");
        assert_eq!(parsed["security"]["ssl-key"], "");
        assert_eq!(parsed["security"]["cluster-ssl-key"], "");
        assert!(!body.contains("session-key.pem"));
        assert!(!body.contains("server-key.pem"));
        assert!(!body.contains("cluster-key.pem"));
    }

    fn req<'a>(method: &'a str, path: &'a str) -> HttpRequest<'a> {
        HttpRequest {
            method,
            path,
            query: None,
            content_type: None,
            body: b"",
        }
    }

    fn post_form<'a>(path: &'a str, body: &'a [u8]) -> HttpRequest<'a> {
        HttpRequest {
            method: "POST",
            path,
            query: None,
            content_type: Some("application/x-www-form-urlencoded"),
            body,
        }
    }

    #[tokio::test]
    async fn index_and_status_include_go_fields() {
        tidb_statistics::handle::bootstrap::store_init_stats_percentage(100.0);
        let ctx = make_ctx(None);

        let idx = dispatch(&req("GET", "/"), &ctx).await;
        assert_eq!(idx.status, 200);
        assert_eq!(idx.header("Content-Type"), Some(util::CONTENT_TYPE_HTML));
        let html = idx.body_str();
        assert!(html.contains("TiDB Status and Metrics Report"));
        assert!(html.contains("<tr><td><a href='/status'>Status</a><td></tr>"));
        assert!(html.contains("<tr><td><a href='/debug/pprof/'>Debug</a><td></tr>"));

        let st = dispatch(&req("GET", "/status"), &ctx).await;
        assert_eq!(st.status, 200);
        let st_body = st.body_str();
        assert!(
            st_body.contains(r#""status":{"init_stats_percentage":100}"#),
            "unexpected /status body: {st_body}"
        );
        let v: serde_json::Value = serde_json::from_str(&st_body).unwrap();
        assert_eq!(v["version"], "8.0.11-TiDB-v8.5.8+tidb-rs.test");
        assert_eq!(v["git_hash"], "deadbeef");
        assert_eq!(v["status"]["init_stats_percentage"], 100);
    }

    #[tokio::test]
    async fn info_and_info_all_and_upgrade_show_parity() {
        let etcd = Arc::new(TestEtcd::default());
        let mut s1 = ServerInfo::new("10.0.0.1".to_owned(), 4000, 10080);
        s1.ddl_id = "node-1".to_owned();
        s1.version = "8.0.11-TiDB-v8.5.8+tidb-rs.abc".to_owned();
        s1.git_hash = "abc".to_owned();
        s1.server_id = 1;

        let mut s2 = ServerInfo::new("10.0.0.2".to_owned(), 4000, 10080);
        s2.ddl_id = "node-2".to_owned();
        s2.version = "8.0.11-TiDB-v8.5.9".to_owned();
        s2.git_hash = "def".to_owned();
        s2.server_id = 2;

        etcd.insert(&s1.key(), s1.to_json().into_bytes());
        etcd.insert(&s2.key(), s2.to_json().into_bytes());
        etcd.insert(&format!("{DDL_OWNER_KEY}/lease1"), b"node-2_0".to_vec());

        let syncer =
            InfoSyncer::new_unregistered(s1.clone(), Some(Arc::clone(&etcd) as _), None, None);
        let ctx = make_ctx(Some(Arc::clone(&syncer)));

        // GET /info
        let info_resp = dispatch(&req("GET", "/info"), &ctx).await;
        assert_eq!(info_resp.status, 200);
        let info_v: serde_json::Value = serde_json::from_slice(&info_resp.body).unwrap();
        assert_eq!(info_v["is_owner"], false);
        assert_eq!(info_v["max_procs"], 8);
        assert_eq!(info_v["gogc"], 0);
        assert_eq!(info_v["ddl_id"], "node-1");
        assert_eq!(info_v["ip"], "10.0.0.1");

        // GET /info/all (mixed versions -> inconsistent)
        let all_resp = dispatch(&req("GET", "/info/all"), &ctx).await;
        assert_eq!(all_resp.status, 200);
        let all_v: serde_json::Value = serde_json::from_slice(&all_resp.body).unwrap();
        assert_eq!(all_v["servers_num"], 2);
        assert_eq!(all_v["owner_id"], "node-2");
        assert!(all_v.get("is_all_server_version_consistent").is_none());
        assert_eq!(
            all_v["all_servers_diff_versions"].as_array().unwrap().len(),
            2
        );
        assert_eq!(all_v["all_servers_info"].as_object().unwrap().len(), 2);

        // POST /upgrade/show in normal state -> Go go-bug-kept double write (40 bytes)
        let normal_upgrade = dispatch(&req("POST", "/upgrade/show"), &ctx).await;
        assert_eq!(normal_upgrade.status, 200);
        assert_eq!(
            normal_upgrade.body_str(),
            "\"The cluster state is normal.\"\"success!\""
        );
        assert_eq!(normal_upgrade.body.len(), 40);

        // GET /upgrade/show -> 400 POST-only error
        let get_upgrade = dispatch(&req("GET", "/upgrade/show"), &ctx).await;
        assert_eq!(get_upgrade.status, 400);
        assert_eq!(get_upgrade.body_str(), "This API only support POST method");

        // POST /upgrade/bogus -> 400 wrong operation
        let bad_upgrade = dispatch(&req("POST", "/upgrade/bogus"), &ctx).await;
        assert_eq!(bad_upgrade.status, 400);
        assert_eq!(bad_upgrade.body_str(), "wrong operation:bogus");

        // POST /upgrade/start -> fenced 400
        let fenced_upgrade = dispatch(&req("POST", "/upgrade/start"), &ctx).await;
        assert_eq!(fenced_upgrade.status, 400);
        assert_eq!(fenced_upgrade.body_str(), fence::READ_ONLY_FENCE_MSG);

        // POST /upgrade/show in upgrading state -> ClusterUpgradeInfo + "success!"
        etcd.insert(
            GLOBAL_SERVER_STATE_KEY,
            br#"{"state":"upgrading"}"#.to_vec(),
        );
        let upgrading = dispatch(&req("POST", "/upgrade/show"), &ctx).await;
        assert_eq!(upgrading.status, 200);
        let body = upgrading.body_str();
        let json_part = body
            .strip_suffix("\"success!\"")
            .expect("must preserve go-bug-kept trailing \"success!\"");
        let uv: serde_json::Value = serde_json::from_str(json_part).unwrap();
        assert_eq!(uv["servers_num"], 2);
        assert_eq!(uv["owner_id"], "node-2");
        assert_eq!(uv["upgraded_percent"], 50);
        assert_eq!(uv["all_servers_diff_info"].as_array().unwrap().len(), 2);

        // POST /labels with JSON `null` succeeds with 200 matching Go json.NewDecoder.
        let null_labels = dispatch(
            &HttpRequest {
                method: "POST",
                path: "/labels",
                query: None,
                content_type: Some("application/json"),
                body: b"null",
            },
            &ctx,
        )
        .await;
        assert_eq!(null_labels.status, 200);
    }

    #[tokio::test]
    async fn settings_get_redacts_keys_and_post_enforces_atomic_fence_and_local_params() {
        let _guard = GLOBAL_CFG_LOCK.lock().await;
        let orig_cfg = Arc::clone(&config::get_global_config());
        let orig_general_log =
            tidb_sessionctx::variable::tidb_vars::ProcessGeneralLog.load(Ordering::SeqCst);
        let orig_ddl_slow =
            tidb_sessionctx::variable::tidb_vars::DDLSlowOprThreshold.load(Ordering::SeqCst);

        config::update_global_config(|c| {
            c.security.ssl_key = "/secret/ssl.key".to_owned();
            c.security.cluster_ssl_key = "/secret/cluster.key".to_owned();
            c.security.session_token_signing_key = "/secret/session.key".to_owned();
            c.cors = "https://ui.local".to_owned();
        });

        let ctx = make_ctx(None);

        // GET /settings -> 200, 1-space indent, private keys redacted, CORS applied.
        let get_resp = dispatch(&req("GET", "/settings"), &ctx).await;
        assert_eq!(get_resp.status, 200);
        assert_eq!(
            get_resp.header("Access-Control-Allow-Origin"),
            Some("https://ui.local")
        );
        assert_eq!(get_resp.header("Access-Control-Allow-Methods"), Some("GET"));
        let body = get_resp.body_str();
        assert!(
            body.starts_with("{\n "),
            "expected 1-space indent: {}",
            &body[..32.min(body.len())]
        );
        assert!(!body.contains("/secret/ssl.key"));
        assert!(!body.contains("/secret/cluster.key"));
        assert!(!body.contains("/secret/session.key"));

        // Mixed POST /settings with a fenced param must reject atomically BEFORE applying local params.
        tidb_sessionctx::variable::tidb_vars::ProcessGeneralLog.store(false, Ordering::SeqCst);
        let fenced_post = dispatch(
            &post_form(
                "/settings",
                b"tidb_general_log=1&tidb_enable_async_commit=1",
            ),
            &ctx,
        )
        .await;
        assert_eq!(fenced_post.status, 400);
        assert_eq!(fenced_post.body_str(), fence::READ_ONLY_FENCE_MSG);
        assert!(
            !tidb_sessionctx::variable::tidb_vars::ProcessGeneralLog.load(Ordering::SeqCst),
            "atomic fence must prevent partial local mutation"
        );

        // Valid local POST /settings applies all local params and returns 200 empty body.
        let ok_post = dispatch(
            &post_form(
                "/settings",
                b"tidb_general_log=1&ddl_slow_threshold=450&check_mb4_value_in_utf8=0&deadlock_history_capacity=42&deadlock_history_collect_retryable=true&transaction_summary_capacity=123&transaction_id_digest_min_duration=250",
            ),
            &ctx,
        )
        .await;
        assert_eq!(ok_post.status, 200);
        assert!(ok_post.body.is_empty());
        assert!(tidb_sessionctx::variable::tidb_vars::ProcessGeneralLog.load(Ordering::SeqCst));
        assert_eq!(
            tidb_sessionctx::variable::tidb_vars::DDLSlowOprThreshold.load(Ordering::SeqCst),
            450
        );
        assert!(
            !config::get_global_config()
                .instance
                .check_mb4_value_in_utf8
                .load()
        );
        assert_eq!(
            config::get_global_config()
                .pessimistic_txn
                .deadlock_history_capacity,
            42
        );
        assert!(
            config::get_global_config()
                .pessimistic_txn
                .deadlock_history_collect_retryable
        );
        assert_eq!(
            config::get_global_config()
                .trx_summary
                .transaction_summary_capacity,
            123
        );
        assert_eq!(
            config::get_global_config()
                .trx_summary
                .transaction_id_digest_min_duration,
            250
        );

        // Out-of-range check returns exact Go error wording.
        let oor = dispatch(
            &post_form("/settings", b"deadlock_history_capacity=10001"),
            &ctx,
        )
        .await;
        assert_eq!(oor.status, 400);
        assert_eq!(
            oor.body_str(),
            "deadlock_history_capacity out of range, should be in 0 to 10000"
        );

        // Non-form Content-Type body is ignored (matching Go req.ParseForm), and invalid UTF-8 `%` does not panic.
        let non_form = dispatch(
            &HttpRequest {
                method: "POST",
                path: "/settings",
                query: None,
                content_type: Some("application/json"),
                body: r#"{"bad":"%中"}"#.as_bytes(),
            },
            &ctx,
        )
        .await;
        assert_eq!(non_form.status, 200);

        let bad_utf8_esc = dispatch(&post_form("/settings", "a=%中".as_bytes()), &ctx).await;
        assert_eq!(bad_utf8_esc.status, 400);

        // Restore global state (including GlobalDeadlockHistory and TXN_SUMMARY_RECORDER).
        tidb_executor::deadlock_history::GlobalDeadlockHistory
            .resize(orig_cfg.pessimistic_txn.deadlock_history_capacity);
        tidb_sessionctx::txninfo::RECORDER
            .resize_summaries(orig_cfg.trx_summary.transaction_summary_capacity);
        tidb_sessionctx::txninfo::RECORDER.set_min_duration(Duration::from_millis(
            orig_cfg.trx_summary.transaction_id_digest_min_duration as u64,
        ));
        config::store_global_config(orig_cfg);
        tidb_sessionctx::variable::tidb_vars::ProcessGeneralLog
            .store(orig_general_log, Ordering::SeqCst);
        tidb_sessionctx::variable::tidb_vars::DDLSlowOprThreshold
            .store(orig_ddl_slow, Ordering::SeqCst);
    }

    #[tokio::test]
    async fn value_handler_dispatch_decodes_row_and_rejects_extra_segments() {
        use base64::Engine as _;

        let ctx = make_ctx(None);
        // Row v2: col 1 = int 42
        let row = vec![0x80, 0x00, 1, 0, 0, 0, 1, 1, 0, 42];
        let b64 = base64::engine::general_purpose::STANDARD.encode(&row);
        let q = format!("rowBin={b64}");

        let ok = dispatch(
            &HttpRequest {
                method: "GET",
                path: "/tables/1/3/0/11",
                query: Some(&q),
                content_type: None,
                body: b"",
            },
            &ctx,
        )
        .await;
        assert_eq!(ok.status, 200);
        assert_eq!(ok.header("Content-Type"), Some(util::CONTENT_TYPE_JSON));
        assert_eq!(ok.body_str(), "\"42\"");

        // Encoded slash inside segment or extra segment -> 404 (matching Go gorilla/mux).
        let slash_404 = dispatch(&req("GET", "/tables/1/3/0/11%2F2"), &ctx).await;
        assert_eq!(slash_404.status, 404);
        let extra_404 = dispatch(&req("GET", "/tables/1/3/0/11/extra"), &ctx).await;
        assert_eq!(extra_404.status, 404);
    }

    #[tokio::test]
    async fn s2b_routes_match_expected_arities_and_reject_mismatches() {
        let ctx = make_ctx(None);

        // Matched S2b routes reach handlers (returning 400 "storage is not available" without
        // storage rather than 404), while unknown ops or wrong segment arities return 404.
        for matched_path in [
            "/tables/test/t1/regions",
            "/tables/test/t1/ranges",
            "/tables/test/t1/disk-usage",
            "/tables/test/t1%28p0%29/regions",
            "/regions/meta",
            "/regions/hot",
            "/regions/42",
            "/mvcc/hex/7480",
            "/mvcc/txn/123/test/t1",
            "/mvcc/key/test/t1",
            "/mvcc/key/test/t1/1",
            "/mvcc/index/test/t1/idx_a",
            "/mvcc/index/test/t1/idx_a/1",
        ] {
            let resp = dispatch(&req("GET", matched_path), &ctx).await;
            assert_eq!(
                resp.status,
                400,
                "expected S2b route {matched_path} to match handler (400 without storage), got {} ({})",
                resp.status,
                resp.body_str()
            );
            assert_eq!(resp.body_str(), "storage is not available");
        }

        for unmatched_path in [
            "/tables/test/t1/unknown",
            "/tables/test/t1",
            "/regions",
            "/regions/42/extra",
            "/mvcc/hex",
            "/mvcc/hex/7480/extra",
            "/mvcc/txn/123/test",
            "/mvcc/txn/123/test/t1/extra",
            "/mvcc/key/test",
            "/mvcc/key/test/t1/1/extra",
            "/mvcc/index/test/t1",
            "/mvcc/index/test/t1/idx_a/1/extra",
            "/mvcc/unknown/a/b",
        ] {
            let resp = dispatch(&req("GET", unmatched_path), &ctx).await;
            assert_eq!(
                resp.status,
                404,
                "expected {unmatched_path} to 404, got {} ({})",
                resp.status,
                resp.body_str()
            );
        }
    }

    #[tokio::test]
    async fn s3b_stats_dump_routes_decode_path_first_and_enforce_arities() {
        let mut ctx = make_ctx(None);

        // Without Domain, matched /stats/dump routes return 400 application/json "domain is not initialized".
        for matched_path in [
            "/stats/dump/test/t1",
            "/stats/dump/test/t1/2025-01-01",
            "/stats/dump/test/t1%2F2025-01-01",
            "/stats/dump/test/a%2Fb",
        ] {
            let resp = dispatch(&req("GET", matched_path), &ctx).await;
            assert_eq!(resp.status, 400, "{matched_path}");
            assert_eq!(resp.header("Content-Type"), Some(util::CONTENT_TYPE_JSON));
            assert_eq!(resp.body_str(), "domain is not initialized");
        }

        // Unmatched arities -> 404.
        for unmatched_path in [
            "/stats/dump",
            "/stats/dump/test",
            "/stats/dump/test/t1/2025-01-01/extra",
            "/stats/dump/test/a%2Fb%2Fc",
        ] {
            let resp = dispatch(&req("GET", unmatched_path), &ctx).await;
            assert_eq!(resp.status, 404, "{unmatched_path}");
        }

        // With a live Domain (historical stats enabled), `/stats/dump/s2b/a%2Fb` routes to the
        // 3-segment history handler and produces `[types:1292]Incorrect datetime value: 'b'`
        // (NOT table-not-found for `a/b`).
        let dom = stats::tests::new_test_domain();
        let mut vars = std::collections::HashMap::new();
        vars.insert("tidb_enable_historical_stats".to_owned(), "ON".to_owned());
        dom.sys_var_cache()
            .rebuild(None, &mut || Ok(vars.clone()))
            .unwrap();
        ctx.domain = Some(dom);

        let resp_encoded_slash = dispatch(&req("GET", "/stats/dump/s2b/a%2Fb"), &ctx).await;
        assert_eq!(resp_encoded_slash.status, 400);
        assert_eq!(
            resp_encoded_slash.header("Content-Type"),
            Some(util::CONTENT_TYPE_JSON)
        );
        assert!(
            resp_encoded_slash
                .body_str()
                .contains("[types:1292]Incorrect datetime value: 'b'"),
            "expected history datetime error for /stats/dump/s2b/a%2Fb, got: {}",
            resp_encoded_slash.body_str()
        );
    }
}
