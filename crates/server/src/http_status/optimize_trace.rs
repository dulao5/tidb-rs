//! go-file: pkg/server/handler/optimizor/optimize_trace.go
//! go-file: pkg/server/handler/optimizor/plan_replayer.go
//!
//! `GET /optimize_trace/dump/{filename}` (`pkg/server/handler/optimizor/optimize_trace.go` and
//! `pkg/server/handler/optimizor/plan_replayer.go:87-193`, block `D03.2`).

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use tidb_domain::InfoSyncer;

use super::util::{
    CONTENT_TYPE_TEXT, CONTENT_TYPE_ZIP, HttpRequest, HttpResponse, format_go_host_port,
    percent_decode_path_segment, query_param_non_empty, write_error,
};

/// Async callback used by `OptimizeTraceHandler` to fetch a trace file from a peer TiDB node's
/// status port (`?forward=true`), returning `Ok(Some(bytes))` on HTTP 200, `Ok(None)` on non-200,
/// or `Err(msg)` on transport/timeout failure.
pub type OptimizeTraceForwardFn = Arc<
    dyn Fn(
            String,
            u32,
            String,
        ) -> Pin<Box<dyn Future<Output = Result<Option<Vec<u8>>, String>> + Send>>
        + Send
        + Sync,
>;

/// Configuration for `GET /optimize_trace/dump/{filename}` (`D03.2` / `D14.2 O-4b`).
#[derive(Clone, Default)]
pub struct OptimizeTraceConfig {
    /// Live `InfoSyncer` for cross-node topology lookup when forwarding dump requests.
    pub info_syncer: Option<Arc<InfoSyncer>>,
    /// This node's advertised address (matched against `topo.ip` to skip self).
    pub advertise_address: String,
    /// This node's status port (matched against `topo.status_port` to skip self).
    pub status_port: u32,
    /// Optional directory override for tests (`None` uses `tidb_domain::optimize_trace::get_optimizer_trace_dir_name()`).
    pub dir_override: Option<PathBuf>,
    /// Peer HTTP GET forwarder wired by the binary transport layer (`tidb-server-bin`).
    pub forward_get: Option<OptimizeTraceForwardFn>,
}

/// Go `optimizor.OptimizeTraceHandler` (`pkg/server/handler/optimizor/optimize_trace.go:30-59`).
#[derive(Clone)]
pub struct OptimizeTraceHandler {
    cfg: OptimizeTraceConfig,
}

/// Go `optimizor.NewOptimizeTraceHandler` (`pkg/server/handler/optimizor/optimize_trace.go:37-43`).
// go: NewOptimizeTraceHandler L1
pub fn new_optimize_trace_handler(cfg: OptimizeTraceConfig) -> OptimizeTraceHandler {
    OptimizeTraceHandler { cfg }
}

impl OptimizeTraceHandler {
    /// Go `OptimizeTraceHandler.ServeHTTP` (`pkg/server/handler/optimizor/optimize_trace.go:45-59`).
    // go: OptimizeTraceHandler.ServeHTTP L1
    pub async fn serve_http(&self, raw_name: &str, req: &HttpRequest<'_>) -> HttpResponse {
        let Some(name) = percent_decode_path_segment(raw_name) else {
            return HttpResponse::with_text(400, CONTENT_TYPE_TEXT, "invalid filename\n");
        };
        if !is_safe_dump_filename(&name) {
            return HttpResponse::with_text(400, CONTENT_TYPE_TEXT, "invalid filename\n");
        }
        let dir = self
            .cfg
            .dir_override
            .clone()
            .unwrap_or_else(tidb_domain::optimize_trace::get_optimizer_trace_dir_name);
        let file_path = dir.join(&name);
        handle_download_file(&self.cfg, &file_path, &name, raw_name, req.query).await
    }
}

/// Returns `true` if `name` is a safe single path component without traversal characters.
// glue: path-traversal guard for dump filenames
pub fn is_safe_dump_filename(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && !name.contains('/')
        && !name.contains('\\')
        && !name.contains("..")
        && !name.contains('\0')
}

/// Go `optimizor.isExists` (`pkg/server/handler/optimizor/plan_replayer.go`).
// go: isExists L1
pub fn is_exists(path: &Path) -> Result<bool, std::io::Error> {
    match std::fs::metadata(path) {
        Ok(_) => Ok(true),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

/// Go `optimizor.handleDownloadFile` (`pkg/server/handler/optimizor/plan_replayer.go:87-193`,
/// read-only optimizer trace subset).
///
/// Serves the local optimizer trace zip when present; otherwise broadcasts to peer TiDB nodes in
/// `InfoSyncer::get_all_tidb_topology` when `forward` is absent/empty.
///
/// Go v8.5.8 parity (`go-bug-kept`): Go calls `w.Write(content)` before `w.Header().Set(...)`, so
/// Go sends `Content-Type: application/zip` (sniffed) and omits `Content-Disposition`.
// go: handleDownloadFile L2 (read-only optimize_trace subset; avoids Go nil-err WriteError panic on 404)
pub async fn handle_download_file(
    cfg: &OptimizeTraceConfig,
    file_path: &Path,
    name: &str,
    raw_name: &str,
    query: Option<&str>,
) -> HttpResponse {
    let is_forwarded = query_param_non_empty(query, "forward");
    let check_path = file_path.to_path_buf();
    let local_read = tokio::task::spawn_blocking(move || match is_exists(&check_path) {
        Ok(true) => std::fs::read(&check_path).map(Some),
        Ok(false) => Ok(None),
        Err(err) => Err(err),
    })
    .await;

    match local_read {
        Ok(Ok(Some(content))) => {
            tidb_base::log_info!(
                "return dump file successfully",
                "filename" => name,
                "forwarded" => is_forwarded
            );
            return HttpResponse::with_bytes(200, CONTENT_TYPE_ZIP, content);
        }
        Ok(Ok(None)) => {}
        Ok(Err(err)) => return write_error(&err.to_string()),
        Err(join_err) => return write_error(&join_err.to_string()),
    }

    let Some(info_syncer) = cfg.info_syncer.as_ref() else {
        tidb_base::log_info!(
            "failed to find dump file",
            "filename" => name,
            "forwarded" => is_forwarded
        );
        return HttpResponse::empty(404);
    };
    if is_forwarded {
        tidb_base::log_info!(
            "failed to find dump file",
            "filename" => name,
            "forwarded" => true
        );
        return HttpResponse::empty(404);
    }

    let topos = match info_syncer.get_all_tidb_topology().await {
        Ok(t) => t,
        Err(err) => return write_error(&err.to_string()),
    };

    if let Some(forward_get) = cfg.forward_get.as_ref() {
        for topo in topos {
            // Match Go `plan_replayer.go:150`: skip self by exact `(topo.ip, topo.status_port)`.
            if topo.ip == cfg.advertise_address && topo.status_port == cfg.status_port {
                continue;
            }
            let remote = u16::try_from(topo.status_port)
                .map(|p| format_go_host_port(&topo.ip, p))
                .unwrap_or_else(|_| format!("{}:{}", topo.ip, topo.status_port));
            match forward_get(topo.ip.clone(), topo.status_port, raw_name.to_owned()).await {
                Ok(Some(content)) => {
                    tidb_base::log_info!(
                        "return dump file successfully in remote server",
                        "filename" => name,
                        "remote-addr" => remote.as_str()
                    );
                    return HttpResponse::with_bytes(200, CONTENT_TYPE_ZIP, content);
                }
                Ok(None) => {
                    tidb_base::log_info!(
                        "can't find file in remote server",
                        "filename" => name,
                        "remote-addr" => remote.as_str()
                    );
                }
                Err(err) => {
                    tidb_base::log_error!(
                        "forward request failed",
                        "remote-addr" => remote.as_str(),
                        "error" => err.as_str()
                    );
                }
            }
        }
    }

    tidb_base::log_info!(
        "can't find dump file in any remote server",
        "filename" => name
    );
    HttpResponse::with_text(
        404,
        CONTENT_TYPE_TEXT,
        format!("can't find dump file {name} in any remote server"),
    )
}
