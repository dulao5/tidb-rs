//! Cluster topology aggregation and filtering helpers (`GetClusterServerInfo`,
//! `FilterClusterServerInfo`, `ServerInfo.ResolveLoopBackAddr`) shared by `CLUSTER_INFO`,
//! `CLUSTER_CONFIG`, and `CLUSTER_{LOAD,HARDWARE,SYSTEMINFO,LOG}` (`D12.13` `CSD6` / `CSD7a`,
//! `specs/D12.13-infoschema-reader/cluster-storage-diag-spec.md` §1.3 & §2).
//!
//! Lives in `tidb-executor` (not `tidb-infoschema`) to keep `tidb-infoschema` free of
//! `tidb-store`/`tidb-domain` dependencies per `layers.toml`.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::time::Duration;

use tidb_base::gostd::json::{self as gojson, Value as GoJsonValue};
use tidb_base::{Error, errors};
use tidb_kv::diag::{DiagStorage, DiagStoreMeta};
use tidb_kv::kv::Storage;
use tidb_sessionctx::stmtctx::StatementContext;

use crate::glue::{ServerInfoEntry, TiCDCServerInfoEntry, TiProxyServerInfoEntry};

/// Matches Go `util.InternalHTTPClient` 5-minute timeout (`pkg/util/misc.go:593,599`).
pub(crate) const INTERNAL_HTTP_TIMEOUT: Duration = Duration::from_secs(300);

/// TiFlash write-node server type label (`pkg/infoschema/tables.go` `TiFlashWrite`).
pub(crate) const TIFLASH_WRITE: &str = "tiflash_write";

const ENGINE_LABEL_KEY: &str = "engine";
const ENGINE_LABEL_TIFLASH: &str = "tiflash";
const ENGINE_ROLE_LABEL_KEY: &str = "engine_role";
const ENGINE_ROLE_LABEL_WRITE: &str = "write";
const STORE_STATE_TOMBSTONE: i32 = 2;

/// One cluster component entry (`infoschema.ServerInfo`, `pkg/infoschema/tables.go:1800-1809`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ClusterServerInfo {
    pub server_type: String,
    pub address: String,
    pub status_addr: String,
    pub version: String,
    pub git_hash: String,
    pub start_timestamp: i64,
    pub server_id: u64,
    pub engine_role: String,
}

impl ClusterServerInfo {
    // go: pkg/infoschema/tables.go ServerInfo.isLoopBackOrUnspecifiedAddr L1
    fn is_loopback_or_unspecified_addr(addr: &str) -> bool {
        let Ok(sock) = addr.parse::<SocketAddr>() else {
            return false;
        };
        let ip = sock.ip();
        ip.is_unspecified() || ip.is_loopback()
    }

    /// Replaces a loopback/unspecified IP in `address` or `status_addr` with the non-loopback IP
    /// from the counterpart field (`infoschema.ServerInfo.ResolveLoopBackAddr`).
    // go: pkg/infoschema/tables.go ServerInfo.ResolveLoopBackAddr L1
    pub(crate) fn resolve_loopback_addr(&mut self) {
        let addr_lo = Self::is_loopback_or_unspecified_addr(&self.address);
        let status_lo = Self::is_loopback_or_unspecified_addr(&self.status_addr);
        if addr_lo && !status_lo {
            if let (Ok(addr), Ok(status)) = (
                self.address.parse::<SocketAddr>(),
                self.status_addr.parse::<SocketAddr>(),
            ) {
                self.address = SocketAddr::new(status.ip(), addr.port()).to_string();
            }
        } else if !addr_lo
            && status_lo
            && let (Ok(addr), Ok(status)) = (
                self.address.parse::<SocketAddr>(),
                self.status_addr.parse::<SocketAddr>(),
            )
        {
            self.status_addr = SocketAddr::new(addr.ip(), status.port()).to_string();
        }
    }
}

/// Etcd-backed topology entries pre-fetched in `build_mem_table` (N2) for `GetClusterServerInfo`.
#[derive(Clone, Debug, Default)]
pub(crate) struct ClusterTopologyInput {
    pub tidb_nodes: Vec<ServerInfoEntry>,
    pub tiproxy_nodes: Vec<TiProxyServerInfoEntry>,
    pub ticdc_nodes: Vec<TiCDCServerInfoEntry>,
}

// glue: net.JoinHostPort equivalent
fn join_host_port(host: &str, port: &str) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

// glue: strips http:// or https:// scheme from PD/microservice URLs (matching Go strings.TrimPrefix)
fn strip_http_scheme(url: &str) -> &str {
    url.strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"))
        .unwrap_or(url)
}

/// Formats a TiDB server version string consistently with TiKV/PD (`infoschema.FormatTiDBVersion`).
/// Note: when `is_default_version` is true and `"TiDB-"` is absent (unreachable with default
/// version strings), Go's `strings.Index` returns `-1` and slices from index 4; Rust returns the
/// original string unchanged.
// go: pkg/infoschema/tables.go FormatTiDBVersion L2 (returns original string unchanged when "TiDB-" is absent instead of Go negative-index slice)
pub(crate) fn format_tidb_version(tidb_version: &str, is_default_version: bool) -> String {
    if is_default_version && let Some(pos) = tidb_version.find("TiDB-") {
        let node_version = &tidb_version[pos + "TiDB-".len()..];
        let node_version = node_version.strip_prefix('v').unwrap_or(node_version);
        return node_version.to_owned();
    }
    tidb_version.to_owned()
}

/// Strips a leading `v` from TiKV/TiFlash store version (`infoschema.FormatStoreServerVersion`).
// go: pkg/infoschema/tables.go FormatStoreServerVersion L1
pub(crate) fn format_store_server_version(version: &str) -> String {
    version.strip_prefix('v').unwrap_or(version).to_owned()
}

// go: pkg/infoschema/tables.go isTiFlashStore L1
fn is_tiflash_store(store: &DiagStoreMeta) -> bool {
    store
        .labels
        .iter()
        .any(|l| l.key == ENGINE_LABEL_KEY && l.value == ENGINE_LABEL_TIFLASH)
}

// go: pkg/infoschema/tables.go isTiFlashWriteNode L1
fn is_tiflash_write_node(store: &DiagStoreMeta) -> bool {
    store
        .labels
        .iter()
        .any(|l| l.key == ENGINE_ROLE_LABEL_KEY && l.value == ENGINE_ROLE_LABEL_WRITE)
}

/// Returns unique `host:port` PD/etcd member endpoints from `Storage::diag_storage`
/// (`infoschema.getEtcdMembers`, `pkg/infoschema/tables.go:2086-2097`).
// go: pkg/infoschema/tables.go getEtcdMembers L2 (resolves endpoints via DiagStorage::pd_http_urls)
pub(crate) async fn get_etcd_members(store: Option<&dyn Storage>) -> Result<Vec<String>, Error> {
    let diag = store
        .and_then(|s| s.diag_storage())
        .ok_or_else(|| errors::new("storage is not an etcd backend"))?;
    let urls = diag.pd_http_urls().await?;
    let mut addrs = Vec::with_capacity(urls.len());
    for u in urls {
        let addr = strip_http_scheme(&u).to_owned();
        if !addr.is_empty() && !addrs.contains(&addr) {
            addrs.push(addr);
        }
    }
    Ok(addrs)
}

// glue: JSON string field extractor on gostd::json::Value object
fn json_str_field(obj: &std::collections::BTreeMap<String, GoJsonValue>, key: &str) -> String {
    match obj.get(key) {
        Some(GoJsonValue::String(s)) => s.clone(),
        _ => String::new(),
    }
}

// glue: JSON i64 field extractor on gostd::json::Value object
fn json_i64_field(obj: &std::collections::BTreeMap<String, GoJsonValue>, key: &str) -> i64 {
    match obj.get(key) {
        Some(GoJsonValue::Int(n)) => *n as i64,
        Some(GoJsonValue::Number(f)) => *f as i64,
        _ => 0,
    }
}

// go: pkg/infoschema/tables.go GetPDServerInfo L2 (uses DiagStorage::http_get_node with pre-resolved etcd members)
pub(crate) async fn get_pd_server_info(
    diag: &dyn DiagStorage,
    members: &[String],
    stmt_ctx: Option<&StatementContext>,
) -> Result<Vec<ClusterServerInfo>, Error> {
    if members.is_empty() {
        return Ok(Vec::new());
    }
    let mut servers = Vec::with_capacity(members.len());
    let mut errs: Vec<Error> = Vec::with_capacity(members.len());
    let headers = [("PD-Allow-follower-handle", "true")];
    for addr in members {
        let url_str = format!("http://{addr}/pd/api/v1/status");
        let resp = match diag
            .http_get_node(
                addr,
                "/pd/api/v1/status",
                &headers,
                None,
                INTERNAL_HTTP_TIMEOUT,
            )
            .await
        {
            Ok(r) => r,
            Err(err) => {
                if let Some(sc) = stmt_ctx {
                    sc.append_warning(err.clone());
                }
                tidb_base::log_warn!(
                    "request pd server info error",
                    "url" => &url_str,
                    "error" => &err,
                );
                errs.push(err);
                continue;
            }
        };
        let raw_val = match gojson::unmarshal(&resp.body) {
            Ok(v) => v,
            Err(msg) => {
                let err = errors::new(msg);
                if let Some(sc) = stmt_ctx {
                    sc.append_warning(err.clone());
                }
                tidb_base::log_warn!(
                    "close pd server info request error",
                    "url" => &url_str,
                    "error" => &err,
                );
                errs.push(err);
                continue;
            }
        };
        let (version, git_hash, start_timestamp) = match &raw_val {
            GoJsonValue::Object(parsed) => {
                let v = json_str_field(parsed, "version");
                let v = v.strip_prefix('v').unwrap_or(&v).to_owned();
                (
                    v,
                    json_str_field(parsed, "git_hash"),
                    json_i64_field(parsed, "start_timestamp"),
                )
            }
            GoJsonValue::Null => (String::new(), String::new(), 0),
            _ => {
                let err = errors::new("pd status response is not a JSON object");
                if let Some(sc) = stmt_ctx {
                    sc.append_warning(err.clone());
                }
                tidb_base::log_warn!(
                    "close pd server info request error",
                    "url" => &url_str,
                    "error" => &err,
                );
                errs.push(err);
                continue;
            }
        };
        servers.push(ClusterServerInfo {
            server_type: "pd".to_owned(),
            address: addr.clone(),
            status_addr: addr.clone(),
            version,
            git_hash,
            start_timestamp,
            server_id: 0,
            engine_role: String::new(),
        });
    }
    if errs.len() == members.len() {
        let joined = errs
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ");
        return Err(errors::new(joined));
    }
    Ok(servers)
}

/// Returns all TSO nodes information of cluster (`infoschema.GetTSOServerInfo`, `pkg/infoschema/tables.go:2010-2012`).
// go: pkg/infoschema/tables.go GetTSOServerInfo L2 (uses DiagStorage::http_get_node with pre-resolved etcd members)
pub(crate) async fn get_tso_server_info(
    diag: &dyn DiagStorage,
    members: &[String],
    stmt_ctx: Option<&StatementContext>,
) -> Result<Vec<ClusterServerInfo>, Error> {
    get_micro_service_server_info(diag, members, "tso", stmt_ctx).await
}

/// Returns all scheduling nodes information of cluster (`infoschema.GetSchedulingServerInfo`, `pkg/infoschema/tables.go:2015-2017`).
// go: pkg/infoschema/tables.go GetSchedulingServerInfo L2 (uses DiagStorage::http_get_node with pre-resolved etcd members)
pub(crate) async fn get_scheduling_server_info(
    diag: &dyn DiagStorage,
    members: &[String],
    stmt_ctx: Option<&StatementContext>,
) -> Result<Vec<ClusterServerInfo>, Error> {
    get_micro_service_server_info(diag, members, "scheduling", stmt_ctx).await
}

// go: pkg/infoschema/tables.go getMicroServiceServerInfo L2 (uses DiagStorage::http_get_node with pre-resolved etcd members)
async fn get_micro_service_server_info(
    diag: &dyn DiagStorage,
    members: &[String],
    service_name: &str,
    stmt_ctx: Option<&StatementContext>,
) -> Result<Vec<ClusterServerInfo>, Error> {
    if members.is_empty() {
        return Ok(Vec::new());
    }
    let headers = [("PD-Allow-follower-handle", "true")];
    let path = format!("/pd/api/v2/ms/members/{service_name}");
    for addr in members {
        let url_str = format!("http://{addr}{path}");
        let resp = match diag
            .http_get_node(addr, &path, &headers, None, INTERNAL_HTTP_TIMEOUT)
            .await
        {
            Ok(r) => r,
            Err(err) => {
                if let Some(sc) = stmt_ctx {
                    sc.append_warning(err.clone());
                }
                tidb_base::log_warn!(
                    "request microservice server info error",
                    "service" => service_name,
                    "url" => &url_str,
                    "error" => &err,
                );
                continue;
            }
        };
        if resp.status != 200 {
            continue;
        }
        let raw_val = match gojson::unmarshal(&resp.body) {
            Ok(v) => v,
            Err(msg) => {
                let err = errors::new(msg);
                if let Some(sc) = stmt_ctx {
                    sc.append_warning(err.clone());
                }
                tidb_base::log_warn!(
                    "close microservice server info request error",
                    "service" => service_name,
                    "url" => &url_str,
                    "error" => &err,
                );
                continue;
            }
        };
        let GoJsonValue::Array(ref items) = raw_val else {
            let err = errors::new("microservice members response is not a JSON array");
            if let Some(sc) = stmt_ctx {
                sc.append_warning(err.clone());
            }
            tidb_base::log_warn!(
                "close microservice server info request error",
                "service" => service_name,
                "url" => &url_str,
                "error" => &err,
            );
            continue;
        };
        let mut servers = Vec::with_capacity(items.len());
        for item in items {
            if let GoJsonValue::Object(ref obj) = *item {
                let raw_addr = json_str_field(obj, "service-addr");
                let svc_addr = strip_http_scheme(&raw_addr).to_owned();
                let raw_ver = json_str_field(obj, "version");
                let version = raw_ver.strip_prefix('v').unwrap_or(&raw_ver).to_owned();
                let git_hash = json_str_field(obj, "git-hash");
                let start_timestamp = json_i64_field(obj, "start-timestamp");
                servers.push(ClusterServerInfo {
                    server_type: service_name.to_owned(),
                    address: svc_addr.clone(),
                    status_addr: svc_addr,
                    version,
                    git_hash,
                    start_timestamp,
                    server_id: 0,
                    engine_role: String::new(),
                });
            }
        }
        return Ok(servers);
    }
    Ok(Vec::new())
}

// go: pkg/infoschema/tables.go GetStoreServerInfo L2 (uses DiagStorage::get_all_stores, no failpoint hooks)
pub(crate) async fn get_store_server_info(
    diag: &dyn DiagStorage,
) -> Result<Vec<ClusterServerInfo>, Error> {
    let stores = diag.get_all_stores(true).await?;
    let mut servers = Vec::with_capacity(stores.len());
    for store in stores {
        if store.state == STORE_STATE_TOMBSTONE {
            continue;
        }
        let server_type = if is_tiflash_store(&store) {
            "tiflash".to_owned()
        } else {
            "tikv".to_owned()
        };
        let engine_role = if is_tiflash_write_node(&store) {
            ENGINE_ROLE_LABEL_WRITE.to_owned()
        } else {
            String::new()
        };
        servers.push(ClusterServerInfo {
            server_type,
            address: store.address,
            status_addr: store.status_address,
            version: format_store_server_version(&store.version),
            git_hash: store.git_hash,
            start_timestamp: store.start_timestamp,
            server_id: 0,
            engine_role,
        });
    }
    Ok(servers)
}

/// Returns the count of TiFlash stores (`infoschema.GetTiFlashStoreCount`, `pkg/infoschema/tables.go:2193-2210`).
///
/// Note: in Go TiDB v8.5.8 this helper is called only from the DDL write path (`pkg/ddl`);
/// on the read-only node it is retained for `D06.6` parity and exercised by unit tests.
// go: pkg/infoschema/tables.go GetTiFlashStoreCount L2 (uses DiagStorage::get_all_stores, no failpoint hooks)
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "D06.6 Go infoschema helper (Go callers are in DDL write path); unit-tested in cluster_info::tests"
    )
)]
pub(crate) async fn get_tiflash_store_count(store: Option<&dyn Storage>) -> Result<u64, Error> {
    let diag = store
        .and_then(|s| s.diag_storage())
        .ok_or_else(|| errors::new("storage is not an TiKV or TiFlash store instance"))?;
    let stores = get_store_server_info(diag).await?;
    let cnt = stores
        .iter()
        .filter(|s| s.server_type == ENGINE_LABEL_TIFLASH)
        .count() as u64;
    Ok(cnt)
}

/// Returns all TiFlash server infos (`infoschema.GetTiFlashServerInfo`, `pkg/infoschema/tables.go:2616-2626`).
///
/// Note: in Go TiDB v8.5.8 this helper is called only from the DDL write path (`pkg/ddl`);
/// on the read-only node it is retained for `D06.6` parity and exercised by unit tests.
// go: pkg/infoschema/tables.go GetTiFlashServerInfo L2 (uses DiagStorage::get_all_stores)
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "D06.6 Go infoschema helper (Go callers are in DDL write path); unit-tested in cluster_info::tests"
    )
)]
pub(crate) async fn get_tiflash_server_info(
    store: Option<&dyn Storage>,
) -> Result<Vec<ClusterServerInfo>, Error> {
    if tidb_base::config::get_global_config().disaggregated_tiflash {
        return Err(tidb_infoschema::table::ErrUnsupportedOp.clone());
    }
    let diag = store
        .and_then(|s| s.diag_storage())
        .ok_or_else(|| errors::new("storage is not an TiKV or TiFlash store instance"))?;
    let servers_info = get_store_server_info(diag).await?;
    let node_types: BTreeSet<String> = [ENGINE_LABEL_TIFLASH.to_owned()].into_iter().collect();
    let empty_addrs: BTreeSet<String> = BTreeSet::new();
    Ok(filter_cluster_server_info(
        servers_info,
        &node_types,
        &empty_addrs,
    ))
}

/// Converts pre-fetched TiDB server entries into `ClusterServerInfo` rows
/// (`infoschema.GetTiDBServerInfo`, `pkg/infoschema/tables.go:1885-1908`).
// go: pkg/infoschema/tables.go GetTiDBServerInfo L2 (reads pre-fetched ServerInfoEntry slice from build_mem_table, N2)
pub(crate) fn get_tidb_server_info(tidb_nodes: &[ServerInfoEntry]) -> Vec<ClusterServerInfo> {
    let is_default_version = tidb_base::config::get_global_config()
        .server_version
        .is_empty();
    let mut servers = Vec::with_capacity(tidb_nodes.len());
    for node in tidb_nodes {
        servers.push(ClusterServerInfo {
            server_type: "tidb".to_owned(),
            address: join_host_port(&node.ip, &node.port.to_string()),
            status_addr: join_host_port(&node.ip, &node.status_port.to_string()),
            version: format_tidb_version(&node.version, is_default_version),
            git_hash: node.git_hash.clone(),
            start_timestamp: node.start_timestamp,
            server_id: node.server_id,
            engine_role: String::new(),
        });
    }
    servers
}

/// Converts pre-fetched TiProxy server entries into `ClusterServerInfo` rows
/// (`infoschema.GetTiProxyServerInfo`, `pkg/infoschema/tables.go:2213-2230`).
// go: pkg/infoschema/tables.go GetTiProxyServerInfo L2 (reads pre-fetched TiProxyServerInfoEntry slice from build_mem_table, N2)
pub(crate) fn get_tiproxy_server_info(
    tiproxy_nodes: &[TiProxyServerInfoEntry],
) -> Vec<ClusterServerInfo> {
    let mut servers = Vec::with_capacity(tiproxy_nodes.len());
    for node in tiproxy_nodes {
        servers.push(ClusterServerInfo {
            server_type: "tiproxy".to_owned(),
            address: join_host_port(&node.ip, &node.port),
            status_addr: join_host_port(&node.ip, &node.status_port),
            version: node.version.clone(),
            git_hash: node.git_hash.clone(),
            start_timestamp: node.start_timestamp,
            server_id: 0,
            engine_role: String::new(),
        });
    }
    servers
}

/// Converts pre-fetched TiCDC server entries into `ClusterServerInfo` rows
/// (`infoschema.GetTiCDCServerInfo`, `pkg/infoschema/tables.go:2233-2250`).
// go: pkg/infoschema/tables.go GetTiCDCServerInfo L2 (reads pre-fetched TiCDCServerInfoEntry slice from build_mem_table, N2)
pub(crate) fn get_ticdc_server_info(
    ticdc_nodes: &[TiCDCServerInfoEntry],
) -> Vec<ClusterServerInfo> {
    let mut servers = Vec::with_capacity(ticdc_nodes.len());
    for node in ticdc_nodes {
        servers.push(ClusterServerInfo {
            server_type: "ticdc".to_owned(),
            address: node.address.clone(),
            status_addr: node.address.clone(),
            version: node.version.clone(),
            git_hash: node.git_hash.clone(),
            start_timestamp: node.start_timestamp,
            server_id: 0,
            engine_role: String::new(),
        });
    }
    servers
}

/// Aggregates all cluster components (`tidb`, `pd`, `tikv`/`tiflash`, `tiproxy`, `ticdc`, `tso`,
/// `scheduling`) in Go's exact retriever order and resolves loopback/unspecified addresses
/// (`infoschema.GetClusterServerInfo`, `pkg/infoschema/tables.go:1840-1882`).
// go: pkg/infoschema/tables.go GetClusterServerInfo L2 (uses pre-fetched ClusterTopologyInput + DiagStorage, no failpoint hooks)
pub(crate) async fn get_cluster_server_info(
    topo: &ClusterTopologyInput,
    store: Option<&dyn Storage>,
    stmt_ctx: Option<&StatementContext>,
) -> Result<Vec<ClusterServerInfo>, Error> {
    let mut servers = get_tidb_server_info(&topo.tidb_nodes);

    let pd_members = get_etcd_members(store).await?;
    let diag = store
        .and_then(|s| s.diag_storage())
        .ok_or_else(|| errors::new("storage is not an etcd backend"))?;

    // 2. PD nodes.
    servers.extend(get_pd_server_info(diag, &pd_members, stmt_ctx).await?);

    // 3. TiKV / TiFlash stores.
    servers.extend(get_store_server_info(diag).await?);

    // 4. TiProxy nodes.
    servers.extend(get_tiproxy_server_info(&topo.tiproxy_nodes));

    // 5. TiCDC nodes.
    servers.extend(get_ticdc_server_info(&topo.ticdc_nodes));

    // 6. TSO & Scheduling microservices.
    servers.extend(get_tso_server_info(diag, &pd_members, stmt_ctx).await?);
    servers.extend(get_scheduling_server_info(diag, &pd_members, stmt_ctx).await?);

    for node in &mut servers {
        node.resolve_loopback_addr();
    }
    Ok(servers)
}

/// Filters `servers_info` by `node_types` and `addresses` (`infoschema.FilterClusterServerInfo`).
// go: pkg/infoschema/tables.go FilterClusterServerInfo L1
pub(crate) fn filter_cluster_server_info(
    servers_info: Vec<ClusterServerInfo>,
    node_types: &BTreeSet<String>,
    addresses: &BTreeSet<String>,
) -> Vec<ClusterServerInfo> {
    if node_types.is_empty() && addresses.is_empty() {
        return servers_info;
    }
    servers_info
        .into_iter()
        .filter(|srv| {
            if !node_types.is_empty() && !node_types.contains(&srv.server_type) {
                return false;
            }
            if !addresses.is_empty() && !addresses.contains(&srv.address) {
                return false;
            }
            true
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use tidb_kv::diag::{
        DiagHttpResponse, DiagLockWaitEntry, DiagLogStream, DiagPdMembers, DiagRegionInfo,
        DiagResourceGroup, DiagSearchLogRequest, DiagServerInfoItem, DiagStoreLabel,
    };
    use tidb_kv::kv::{Client, KvFuture, Snapshot, Transaction, TxnOption};
    use tidb_kv::version::Version;

    use super::*;

    struct ClusterMockStore {
        pd_urls: Vec<String>,
        stores: Vec<DiagStoreMeta>,
        node_responses: HashMap<(String, String), Result<DiagHttpResponse, String>>,
    }

    impl DiagStorage for ClusterMockStore {
        fn get_all_stores(&self, exclude_tombstone: bool) -> KvFuture<'_, Vec<DiagStoreMeta>> {
            let out = self
                .stores
                .iter()
                .filter(|s| !exclude_tombstone || s.state != STORE_STATE_TOMBSTONE)
                .cloned()
                .collect();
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
            let urls = self.pd_urls.clone();
            Box::pin(async move { Ok(urls) })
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
            _: &'a [(&'a str, &'a str)],
            _: Option<&'a [u8]>,
            _: Duration,
        ) -> KvFuture<'a, DiagHttpResponse> {
            let res = self
                .node_responses
                .get(&(addr.to_owned(), path.to_owned()))
                .cloned()
                .unwrap_or_else(|| {
                    Ok(DiagHttpResponse {
                        status: 404,
                        body: b"not found".to_vec(),
                    })
                });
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

    impl Storage for ClusterMockStore {
        fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            Box::pin(async { Err(errors::new("unused")) })
        }
        fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
            unimplemented!("unused")
        }
        fn get_client(&self) -> Arc<dyn Client> {
            unimplemented!("unused")
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "cluster-mock".to_owned()
        }
        fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
            Box::pin(async { Ok(Version { ver: 1 }) })
        }
        fn name(&self) -> String {
            "cluster-mock".to_owned()
        }
        fn describe(&self) -> String {
            "cluster-mock".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
        fn diag_storage(&self) -> Option<&dyn DiagStorage> {
            Some(self)
        }
    }

    #[test]
    fn csd6_helpers_format_resolve_and_filter() {
        assert_eq!(format_tidb_version("5.7.25-TiDB-v8.5.8", true), "8.5.8");
        assert_eq!(
            format_tidb_version("5.7.25-TiDB-v8.5.8-alpha-1", true),
            "8.5.8-alpha-1"
        );
        assert_eq!(format_tidb_version("custom-ver", false), "custom-ver");
        assert_eq!(format_store_server_version("v8.5.8"), "8.5.8");
        assert_eq!(format_store_server_version("8.5.8"), "8.5.8");

        let mut s1 = ClusterServerInfo {
            address: "127.0.0.1:4000".to_owned(),
            status_addr: "10.0.0.5:10080".to_owned(),
            ..ClusterServerInfo::default()
        };
        s1.resolve_loopback_addr();
        assert_eq!(s1.address, "10.0.0.5:4000");

        let mut s2 = ClusterServerInfo {
            address: "10.0.0.5:20160".to_owned(),
            status_addr: "0.0.0.0:20180".to_owned(),
            ..ClusterServerInfo::default()
        };
        s2.resolve_loopback_addr();
        assert_eq!(s2.status_addr, "10.0.0.5:20180");

        let filtered = filter_cluster_server_info(
            vec![
                ClusterServerInfo {
                    server_type: "tidb".to_owned(),
                    address: "10.0.0.1:4000".to_owned(),
                    ..ClusterServerInfo::default()
                },
                ClusterServerInfo {
                    server_type: "tikv".to_owned(),
                    address: "10.0.0.2:20160".to_owned(),
                    ..ClusterServerInfo::default()
                },
            ],
            &["tikv".to_owned()].into_iter().collect(),
            &BTreeSet::new(),
        );
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].address, "10.0.0.2:20160");
    }

    #[tokio::test]
    async fn csd6_get_cluster_server_info_aggregates_and_warns_on_partial_pd_failure() {
        let mut node_responses = HashMap::new();
        node_responses.insert(
            ("10.0.0.1:2379".to_owned(), "/pd/api/v1/status".to_owned()),
            Ok(DiagHttpResponse {
                status: 200,
                body: br#"{"version":"v8.5.8","git_hash":"pdhash","start_timestamp":1700000000}"#
                    .to_vec(),
            }),
        );
        node_responses.insert(
            ("10.0.0.2:2379".to_owned(), "/pd/api/v1/status".to_owned()),
            Err("connection refused".to_owned()),
        );
        node_responses.insert(
            (
                "10.0.0.1:2379".to_owned(),
                "/pd/api/v2/ms/members/tso".to_owned(),
            ),
            Ok(DiagHttpResponse {
                status: 200,
                body: br#"[{"service-addr":"http://10.0.0.9:3379","version":"v8.5.8","git-hash":"tsohash","start-timestamp":1700000001}]"#.to_vec(),
            }),
        );
        // scheduling returns 404 -> silently skipped.
        let mock = ClusterMockStore {
            pd_urls: vec![
                "http://10.0.0.1:2379".to_owned(),
                "http://10.0.0.2:2379".to_owned(),
            ],
            stores: vec![
                DiagStoreMeta {
                    id: 1,
                    address: "10.0.0.3:20160".to_owned(),
                    status_address: "10.0.0.3:20180".to_owned(),
                    state: 0,
                    version: "v8.5.8".to_owned(),
                    git_hash: "kvhash".to_owned(),
                    start_timestamp: 1700000002,
                    ..DiagStoreMeta::default()
                },
                DiagStoreMeta {
                    id: 2,
                    address: "10.0.0.4:3930".to_owned(),
                    status_address: "10.0.0.4:20292".to_owned(),
                    state: 0,
                    version: "v8.5.8".to_owned(),
                    git_hash: "tfhash".to_owned(),
                    start_timestamp: 1700000003,
                    labels: vec![
                        DiagStoreLabel {
                            key: "engine".to_owned(),
                            value: "tiflash".to_owned(),
                        },
                        DiagStoreLabel {
                            key: "engine_role".to_owned(),
                            value: "write".to_owned(),
                        },
                    ],
                    ..DiagStoreMeta::default()
                },
                DiagStoreMeta {
                    id: 3,
                    address: "10.0.0.5:20160".to_owned(),
                    state: STORE_STATE_TOMBSTONE,
                    ..DiagStoreMeta::default()
                },
            ],
            node_responses,
        };
        let topo = ClusterTopologyInput {
            tidb_nodes: vec![ServerInfoEntry {
                ddl_id: "d1".to_owned(),
                ip: "10.0.0.10".to_owned(),
                port: 4000,
                status_port: 10080,
                version: "8.0.11-TiDB-v8.5.8".to_owned(),
                git_hash: "dbhash".to_owned(),
                start_timestamp: 1700000004,
                server_id: 99,
                ..ServerInfoEntry::default()
            }],
            tiproxy_nodes: vec![TiProxyServerInfoEntry {
                ip: "10.0.0.11".to_owned(),
                port: "6000".to_owned(),
                status_port: "3080".to_owned(),
                version: "1.3.3".to_owned(),
                git_hash: "pxhash".to_owned(),
                start_timestamp: 1700000005,
            }],
            ticdc_nodes: vec![TiCDCServerInfoEntry {
                address: "10.0.0.12:8300".to_owned(),
                version: "8.5.8".to_owned(),
                git_hash: "cdchash".to_owned(),
                start_timestamp: 1700000006,
            }],
        };

        let sc = tidb_sessionctx::stmtctx::new_stmt_ctx();
        let servers = get_cluster_server_info(&topo, Some(&mock), Some(&sc))
            .await
            .unwrap();
        let types: Vec<&str> = servers.iter().map(|s| s.server_type.as_str()).collect();
        assert_eq!(
            types,
            vec!["tidb", "pd", "tikv", "tiflash", "tiproxy", "ticdc", "tso"]
        );
        assert_eq!(servers[0].version, "8.5.8");
        assert_eq!(servers[0].server_id, 99);
        assert_eq!(servers[1].address, "10.0.0.1:2379");
        assert_eq!(servers[3].engine_role, "write");
        assert_eq!(servers[6].address, "10.0.0.9:3379");
        assert_eq!(sc.warning_count(), 1);

        // When all PD members fail, returns an error joining all PD failures.
        let all_fail = ClusterMockStore {
            pd_urls: vec!["http://10.0.0.2:2379".to_owned()],
            stores: Vec::new(),
            node_responses: HashMap::from([(
                ("10.0.0.2:2379".to_owned(), "/pd/api/v1/status".to_owned()),
                Err("pd unreachable".to_owned()),
            )]),
        };
        let err = get_cluster_server_info(&ClusterTopologyInput::default(), Some(&all_fail), None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("pd unreachable"));
    }

    #[tokio::test]
    async fn tiflash_helpers_and_etcd_members_match_go() {
        let mock = ClusterMockStore {
            pd_urls: vec![
                "http://10.0.0.1:2379".to_owned(),
                "https://10.0.0.2:2379".to_owned(),
                "http://10.0.0.1:2379".to_owned(),
            ],
            stores: vec![
                DiagStoreMeta {
                    id: 1,
                    address: "10.0.0.3:20160".to_owned(),
                    status_address: "10.0.0.3:20180".to_owned(),
                    version: "v8.5.8".to_owned(),
                    git_hash: "kv1".to_owned(),
                    start_timestamp: 100,
                    state: 0,
                    labels: Vec::new(),
                    ..DiagStoreMeta::default()
                },
                DiagStoreMeta {
                    id: 2,
                    address: "10.0.0.4:3930".to_owned(),
                    status_address: "10.0.0.4:20292".to_owned(),
                    version: "v8.5.8".to_owned(),
                    git_hash: "tf1".to_owned(),
                    start_timestamp: 200,
                    state: 0,
                    labels: vec![DiagStoreLabel {
                        key: "engine".to_owned(),
                        value: "tiflash".to_owned(),
                    }],
                    ..DiagStoreMeta::default()
                },
                DiagStoreMeta {
                    id: 3,
                    address: "10.0.0.5:3930".to_owned(),
                    status_address: "10.0.0.5:20292".to_owned(),
                    version: "v8.5.8".to_owned(),
                    git_hash: "tf2".to_owned(),
                    start_timestamp: 300,
                    state: STORE_STATE_TOMBSTONE,
                    labels: vec![DiagStoreLabel {
                        key: "engine".to_owned(),
                        value: "tiflash".to_owned(),
                    }],
                    ..DiagStoreMeta::default()
                },
            ],
            node_responses: HashMap::new(),
        };

        let members = get_etcd_members(Some(&mock)).await.unwrap();
        assert_eq!(members, vec!["10.0.0.1:2379", "10.0.0.2:2379"]);
        assert!(get_etcd_members(None).await.is_err());

        let cnt = get_tiflash_store_count(Some(&mock)).await.unwrap();
        assert_eq!(cnt, 1);
        let tf = get_tiflash_server_info(Some(&mock)).await.unwrap();
        assert_eq!(tf.len(), 1);
        assert_eq!(tf[0].server_type, "tiflash");
        assert_eq!(tf[0].address, "10.0.0.4:3930");
        assert_eq!(tf[0].version, "8.5.8");
    }
}
