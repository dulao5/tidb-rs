//! Uniform read-only node fence for write/DDL/scheduling/ingest/TiFlash/test/Go-debug HTTP
//! status-port endpoints (`specs/D03.2-http-status/spec.md` §5.1, Decisions A/B/C).

use super::util::{HttpResponse, write_error};

/// Plain-text error returned for every fenced HTTP status endpoint and fenced `POST /settings`
/// cluster-write parameter (HTTP `400 Bad Request`, `text/plain; charset=utf-8`, matching Go
/// `handler.WriteError`, no trailing newline).
pub const READ_ONLY_FENCE_MSG: &str = "this HTTP API is not supported on a read-only tidb-rs node; please execute it on a Go TiDB node";

/// Builds the uniform read-only fence response (HTTP `400 Bad Request` plain text).
// glue: D03.2 read-only HTTP fence response
pub fn read_only_fence_response() -> HttpResponse {
    write_error(READ_ONLY_FENCE_MSG)
}

/// Returns `true` if `path` matches one of the 16 fenced route groups that mutate cluster/DDL/PD
/// state, write local dump tasks, trigger failpoints/tests, or serve Go-only debug/web-UI routes.
// glue: D03.2 read-only HTTP fence path matcher
pub fn is_fenced_path(path: &str) -> bool {
    // 1. Cluster upgrade write operations (read-only /upgrade/show is handled separately).
    if matches!(path, "/upgrade/start" | "/upgrade/finish") {
        return true;
    }

    // 2. DDL owner resign.
    if path == "/ddl/owner/resign" {
        return true;
    }

    // 3. PD region scatter write operations: /tables/{db}/{table}/{scatter,stop-scatter}.
    if let Some(rest) = path.strip_prefix("/tables/") {
        let mut parts = rest.split('/');
        if let (Some(db), Some(table), Some(op), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
            && !db.is_empty()
            && !table.is_empty()
            && matches!(op, "scatter" | "stop-scatter")
        {
            return true;
        }
    }

    // 4. Deprecated TiFlash replica endpoint.
    if path == "/tiflash/replica-deprecated" {
        return true;
    }

    // 5. Lightning ingest concurrency settings (4 endpoints).
    if matches!(
        path,
        "/ingest/max-batch-split-ranges"
            | "/ingest/max-split-ranges-per-sec"
            | "/ingest/max-ingest-inflight"
            | "/ingest/max-ingest-per-sec"
    ) {
        return true;
    }

    // 6. Stats priority queue / plan replayer / extract task (Decision A).
    if matches!(path, "/stats/priority-queue" | "/extract_task/dump") {
        return true;
    }
    if let Some(name) = path.strip_prefix("/plan_replayer/dump/")
        && !name.is_empty()
        && !name.contains('/')
    {
        return true;
    }

    // 7. Go-specific debug routes (Decision C).
    if matches!(
        path,
        "/debug/ballast-object-sz" | "/debug/gogc" | "/debug/zip"
    ) {
        return true;
    }

    // 8. Legacy appdash Web UI and static assets (Decision C).
    if path == "/web/trace" || path.starts_with("/web/trace/") || path.starts_with("/static/") {
        return true;
    }

    // 9. Test / failpoint / DDL hook / TTL trigger routes (Decision B).
    if path.starts_with("/fail/") || path == "/test/ddl/hook" {
        return true;
    }
    if let Some(rest) = path.strip_prefix("/test/ttl/trigger/") {
        let mut parts = rest.split('/');
        if let (Some(db), Some(table), None) = (parts.next(), parts.next(), parts.next())
            && !db.is_empty()
            && !table.is_empty()
        {
            return true;
        }
    }
    if let Some(rest) = path.strip_prefix("/test/") {
        let mut parts = rest.split('/');
        if let (Some(mod_name), Some(op), None) = (parts.next(), parts.next(), parts.next())
            && !mod_name.is_empty()
            && !op.is_empty()
        {
            return true;
        }
    }

    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fenced_paths_cover_all_16_groups_without_shadowing_readonly_routes() {
        let fenced = [
            "/upgrade/start",
            "/upgrade/finish",
            "/ddl/owner/resign",
            "/tables/test/t1/scatter",
            "/tables/test/t1/stop-scatter",
            "/tiflash/replica-deprecated",
            "/ingest/max-batch-split-ranges",
            "/ingest/max-split-ranges-per-sec",
            "/ingest/max-ingest-inflight",
            "/ingest/max-ingest-per-sec",
            "/stats/priority-queue",
            "/plan_replayer/dump/replayer_123.zip",
            "/extract_task/dump",
            "/debug/ballast-object-sz",
            "/debug/gogc",
            "/debug/zip",
            "/web/trace",
            "/web/trace/123",
            "/static/app.js",
            "/fail/github.com/pingcap/tidb/pkg/ddl/foo",
            "/test/gc/resolvelock",
            "/test/ddl/hook",
            "/test/ttl/trigger/test/t1",
        ];
        for path in fenced {
            assert!(is_fenced_path(path), "expected fenced: {path}");
        }

        let not_fenced = [
            "/",
            "/status",
            "/health",
            "/metrics",
            "/config",
            "/info",
            "/info/all",
            "/labels",
            "/settings",
            "/upgrade/show",
            "/upgrade/bogus",
            "/optimize_trace/dump/trace.zip",
            "/tables/test/t1/regions",
            "/tables/test/t1/ranges",
            "/tables/test/t1/disk-usage",
            "/tables/1/3/0/11",
            "/stats/dump/test/t1",
            "/debug/pprof/profile",
            "/debug/route",
            "/schema",
            "/ddl/history",
        ];
        for path in not_fenced {
            assert!(!is_fenced_path(path), "must NOT be fenced: {path}");
        }
    }
}
