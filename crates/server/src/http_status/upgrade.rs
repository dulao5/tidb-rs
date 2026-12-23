//! go-file: pkg/server/handler/upgrade_handler.go
//!
//! `POST /upgrade/{op}` (`pkg/server/handler/upgrade_handler.go`, block `D03.2`).

use std::collections::BTreeMap;

use serde::Serialize;
use tidb_domain::infosync::{STATE_UPGRADING, ServerVersionInfo};

use super::HttpStatusContext;
use super::fence::read_only_fence_response;
use super::util::{CONTENT_TYPE_JSON, HttpRequest, HttpResponse, marshal_go_indent_1, write_error};

/// Go `handler.SimpleServerInfo` (`pkg/server/handler/upgrade_handler.go:126-132`).
#[derive(Serialize)]
struct SimpleServerInfo {
    version: String,
    git_hash: String,
    ddl_id: String,
    ip: String,
    listening_port: u32,
    server_id: u64,
}

/// Go `handler.ClusterUpgradeInfo` (`pkg/server/handler/upgrade_handler.go:135-141`).
#[derive(Serialize)]
struct ClusterUpgradeInfo {
    #[serde(skip_serializing_if = "is_zero_usize")]
    servers_num: usize,
    owner_id: String,
    upgraded_percent: usize,
    #[serde(
        rename = "is_all_server_version_consistent",
        skip_serializing_if = "is_false"
    )]
    is_all_upgraded: bool,
    #[serde(
        rename = "all_servers_diff_info",
        skip_serializing_if = "Vec::is_empty"
    )]
    all_servers_diff_infos: Vec<SimpleServerInfo>,
}

fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

fn is_false(v: &bool) -> bool {
    !*v
}

/// Handler for `/upgrade/{op}` (`pkg/server/handler/upgrade_handler.go:33-216`).
#[derive(Clone, Default)]
pub struct ClusterUpgradeHandler;

/// Go `NewClusterUpgradeHandler` (`pkg/server/handler/upgrade_handler.go:38-40`).
// go: NewClusterUpgradeHandler L1
pub fn new_cluster_upgrade_handler() -> ClusterUpgradeHandler {
    ClusterUpgradeHandler
}

impl ClusterUpgradeHandler {
    /// Go `ClusterUpgradeHandler.ServeHTTP` (`pkg/server/handler/upgrade_handler.go:43-83`).
    ///
    /// - `start` / `finish` are fenced across all methods on read-only `tidb-rs` nodes (Decision B).
    /// - Non-`POST` returns `400` `"This API only support POST method"`.
    /// - Unknown `op` returns `400` `"wrong operation:<op>"`.
    /// - `POST /upgrade/show` preserves Go's `go-bug-kept` double-write quirk (`upgrade_handler.go:59,79`,
    ///   finalized Decision D2): appends `"success!"` immediately after the JSON payload from
    ///   `showUpgrade` (e.g. `"The cluster state is normal.""success!"`, 40 bytes).
    // go: ClusterUpgradeHandler.ServeHTTP L1
    pub async fn serve_http(
        &self,
        op: &str,
        req: &HttpRequest<'_>,
        ctx: &HttpStatusContext,
    ) -> HttpResponse {
        if matches!(op, "start" | "finish") {
            return read_only_fence_response();
        }
        if req.method != "POST" {
            return write_error("This API only support POST method");
        }
        if op != "show" {
            return write_error(&format!("wrong operation:{op}"));
        }

        match self.show_upgrade(ctx).await {
            Ok(first_json) => {
                // go-bug-kept (D2, owner 2026-12-18 policy): Go `upgrade_handler.go:59,79` calls
                // `WriteData(w, ...)` in `showUpgrade` and falls through to `WriteData(w, "success!")`.
                let mut combined = first_json;
                combined.push_str("\"success!\"");
                HttpResponse::with_text(200, CONTENT_TYPE_JSON, combined)
            }
            Err(err) => {
                tidb_base::log_info!(
                    "upgrade operation failed",
                    "category" => "upgrading",
                    "operation" => op,
                    "hasDone" => false
                );
                write_error(&err)
            }
        }
    }

    /// Go `ClusterUpgradeHandler.showUpgrade` (`pkg/server/handler/upgrade_handler.go:143-216`).
    // go: ClusterUpgradeHandler.showUpgrade L2 (reads /tidb/server/global_state via InfoSyncer; guards empty server map)
    async fn show_upgrade(&self, ctx: &HttpStatusContext) -> Result<String, String> {
        let Some(syncer) = ctx.info_syncer.as_ref() else {
            return marshal_go_indent_1(&"The cluster state is normal.");
        };

        let state = syncer
            .get_global_server_state()
            .await
            .map_err(|e| e.to_string())?;
        if state != STATE_UPGRADING {
            return marshal_go_indent_1(&"The cluster state is normal.");
        }

        let all_servers_map = syncer
            .get_all_server_info()
            .await
            .map_err(|e| e.to_string())?;
        let owner_id = syncer.get_ddl_owner_id().await.map_err(|e| e.to_string())?;

        if all_servers_map.is_empty() {
            return Err("no server information found".to_owned());
        }

        let all_servers: BTreeMap<_, _> = all_servers_map.into_iter().collect();
        let mut versions_count: BTreeMap<(String, String), usize> = BTreeMap::new();
        for info in all_servers.values() {
            *versions_count
                .entry((info.version.clone(), info.git_hash.clone()))
                .or_insert(0) += 1;
        }
        // Match Go `upgrade_handler.go:186-191`: pick the entry with the lexicographically largest
        // `Version` string (`strings.Compare(maxVerInfo.Version, k.Version) < 0`).
        let mut max_ver: Option<(ServerVersionInfo, usize)> = None;
        for ((version, git_hash), count) in versions_count {
            let replace = match &max_ver {
                None => true,
                Some((cur, _)) => cur.version.as_str() < version.as_str(),
            };
            if replace {
                max_ver = Some((ServerVersionInfo { version, git_hash }, count));
            }
        }
        let max_count = max_ver.map_or(0, |(_, c)| c);
        let servers_num = all_servers.len();
        let upgraded_percent = (max_count * 100) / servers_num;
        let is_all_upgraded = upgraded_percent == 100;

        let all_servers_diff_infos = if is_all_upgraded {
            Vec::new()
        } else {
            all_servers
                .into_values()
                .map(|info| SimpleServerInfo {
                    version: info.version,
                    git_hash: info.git_hash,
                    ddl_id: info.ddl_id,
                    ip: info.ip,
                    listening_port: info.listening_port,
                    server_id: info.server_id,
                })
                .collect()
        };

        let upgrade_info = ClusterUpgradeInfo {
            servers_num,
            owner_id,
            upgraded_percent,
            is_all_upgraded,
            all_servers_diff_infos,
        };
        marshal_go_indent_1(&upgrade_info)
    }
}
