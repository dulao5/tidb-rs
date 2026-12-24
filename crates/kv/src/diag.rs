//! Pure-Rust cluster/storage diagnostic DTOs and [`DiagStorage`] trait (`D12.13` `CSD1`,
//! `specs/D12.13-infoschema-reader/cluster-storage-diag-spec.md` §3.3).
//!
//! Lives in `tidb-kv` (rank 5) with zero `tikv-client` / `tonic` / `prost` dependencies so
//! `tidb-executor` can consume diagnostic RPCs/HTTP/streams through [`crate::kv::Storage`]
//! and unit tests can inject in-memory mocks cleanly.

use std::time::Duration;

use futures::stream::BoxStream;
use tidb_base::Error;

use crate::kv::KvFuture;

/// Pure-Rust store label (`metapb.StoreLabel`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiagStoreLabel {
    pub key: String,
    pub value: String,
}

/// Pure-Rust store metadata (`metapb.Store`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiagStoreMeta {
    pub id: u64,
    pub address: String,
    pub status_address: String,
    pub peer_address: String,
    pub state: i32,
    pub node_state: i32,
    pub version: String,
    pub git_hash: String,
    pub start_timestamp: i64,
    pub deploy_path: String,
    pub labels: Vec<DiagStoreLabel>,
}

/// Pure-Rust region summary (`RegionWithLeader`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiagRegionInfo {
    pub id: u64,
    pub start_key: Vec<u8>,
    pub end_key: Vec<u8>,
    pub leader_store_id: Option<u64>,
}

/// Pure-Rust region peer metadata (`metapb.Peer`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiagRegionPeer {
    pub id: u64,
    pub store_id: u64,
    pub role: i32,
    pub is_witness: bool,
}

/// Pure-Rust region metadata with full peer list and leader (`client-go` `locate.Region`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiagRegionWithLeader {
    pub id: u64,
    pub start_key: Vec<u8>,
    pub end_key: Vec<u8>,
    pub conf_ver: u64,
    pub version: u64,
    pub peers: Vec<DiagRegionPeer>,
    pub leader: Option<DiagRegionPeer>,
}

/// Pure-Rust in-flight snapshot lock-resolution entry (`client-go` `txnlock.ResolvingLock`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiagResolvingLock {
    pub txn_id: u64,
    pub lock_txn_id: u64,
    pub key: Vec<u8>,
    pub primary: Vec<u8>,
}

/// Pure-Rust PD member summary (`pdpb.Member`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiagPdMember {
    pub name: String,
    pub member_id: u64,
    pub client_urls: Vec<String>,
    pub peer_urls: Vec<String>,
    pub deploy_path: String,
    pub binary_version: String,
    pub git_hash: String,
}

/// Pure-Rust PD membership response (`pdpb.GetMembersResponse`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiagPdMembers {
    pub members: Vec<DiagPdMember>,
    pub leader: Option<DiagPdMember>,
}

/// Raw HTTP status code and response body returned by PD or node diagnostic HTTP endpoints.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiagHttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
}

impl DiagHttpResponse {
    /// Formats `self.status` like Go's `http.Response.Status` (`"404 Not Found"`, or `"599"`
    /// when the status code has no standard IANA canonical reason phrase).
    // glue: Go net/http.Response.Status formatting ("<code> <reason>")
    pub fn status_text(&self) -> String {
        match http::StatusCode::from_u16(self.status)
            .ok()
            .and_then(|s| s.canonical_reason())
        {
            Some(reason) => format!("{} {reason}", self.status),
            None => self.status.to_string(),
        }
    }
}

/// Pure-Rust runaway rule (`resource_manager.RunawayRule`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiagRunawayRule {
    pub exec_elapsed_time_ms: u64,
    pub processed_keys: i64,
    pub request_unit: i64,
}

/// Pure-Rust runaway watch config (`resource_manager.RunawayWatch`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiagRunawayWatch {
    pub tp: i32,
    pub lasting_duration_ms: i64,
}

/// Pure-Rust runaway settings (`resource_manager.RunawaySettings`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiagRunawaySettings {
    pub rule: Option<DiagRunawayRule>,
    pub action: i32,
    pub watch: Option<DiagRunawayWatch>,
    pub switch_group_name: String,
}

/// Pure-Rust background task settings (`resource_manager.BackgroundSettings`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiagBackgroundSettings {
    pub job_types: Vec<String>,
    pub utilization_limit: u64,
}

/// Pure-Rust resource group definition (`resource_manager.ResourceGroup`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiagResourceGroup {
    pub name: String,
    pub mode: i32,
    pub fill_rate: u64,
    pub burst_limit: i64,
    pub priority: u32,
    pub runaway_settings: Option<DiagRunawaySettings>,
    pub background_settings: Option<DiagBackgroundSettings>,
}

/// Pure-Rust TiKV lock-wait entry (`deadlock.WaitForEntry`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiagLockWaitEntry {
    pub txn: u64,
    pub wait_for_txn: u64,
    pub key_hash: u64,
    pub key: Vec<u8>,
    pub resource_group_tag: Vec<u8>,
    pub wait_time: u64,
}

/// Pure-Rust node hardware/load/system info item (`diagnosticspb.ServerInfoItem`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiagServerInfoItem {
    pub tp: String,
    pub name: String,
    pub pairs: Vec<(String, String)>,
}

/// Pure-Rust log entry returned by `Diagnostics.SearchLog` (`diagnosticspb.LogMessage`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiagLogMessage {
    pub time: i64,
    pub level: i32,
    pub message: String,
}

/// Request parameters for streaming `Diagnostics.SearchLog`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DiagSearchLogRequest {
    pub start_time: i64,
    pub end_time: i64,
    pub levels: Vec<i32>,
    pub patterns: Vec<String>,
    pub target: i32,
}

/// Streaming batch receiver for `CLUSTER_LOG` (`Diagnostics.SearchLog`).
pub type DiagLogStream = BoxStream<'static, Result<Vec<DiagLogMessage>, Error>>;

/// Dependency-inverted read-only diagnostic transport exposed by [`crate::kv::Storage::diag_storage`].
// glue: N0 dependency inversion for D12.13 cluster-storage-diag transport (CSD1)
pub trait DiagStorage: Send + Sync {
    // glue: DiagStorage method
    fn get_all_stores(&self, exclude_tombstone: bool) -> KvFuture<'_, Vec<DiagStoreMeta>>;

    // glue: DiagStorage method
    fn get_cached_tikv_stores(&self) -> KvFuture<'_, Vec<DiagStoreMeta>>;

    // glue: DiagStorage method
    fn get_store(&self, store_id: u64) -> KvFuture<'_, DiagStoreMeta>;

    // glue: DiagStorage method
    fn get_region_by_id(&self, region_id: u64) -> KvFuture<'_, Option<DiagRegionInfo>>;

    // glue: DiagStorage method
    fn get_members(&self) -> KvFuture<'_, DiagPdMembers>;

    // glue: DiagStorage method
    fn pd_http_urls(&self) -> KvFuture<'_, Vec<String>>;

    // glue: DiagStorage method
    fn pd_http_get<'a>(
        &'a self,
        path: &'a str,
        headers: &'a [(&'a str, &'a str)],
        body: Option<&'a [u8]>,
        timeout: Duration,
    ) -> KvFuture<'a, DiagHttpResponse>;

    // glue: DiagStorage method
    fn http_get_node<'a>(
        &'a self,
        addr: &'a str,
        path: &'a str,
        headers: &'a [(&'a str, &'a str)],
        body: Option<&'a [u8]>,
        timeout: Duration,
    ) -> KvFuture<'a, DiagHttpResponse>;

    // glue: DiagStorage method
    fn list_resource_groups(&self) -> KvFuture<'_, Vec<DiagResourceGroup>>;

    // glue: DiagStorage method
    fn get_lock_wait_info<'a>(
        &'a self,
        store_addr: &'a str,
        timeout: Duration,
    ) -> KvFuture<'a, Vec<DiagLockWaitEntry>>;

    // glue: DiagStorage method
    fn get_ti_flash_system_table<'a>(
        &'a self,
        store_addr: &'a str,
        sql: &'a str,
        timeout: Duration,
    ) -> KvFuture<'a, Vec<u8>>;

    // glue: DiagStorage method
    fn fetch_server_info<'a>(
        &'a self,
        addr: &'a str,
        info_tp: i32,
        timeout: Duration,
    ) -> KvFuture<'a, Vec<DiagServerInfoItem>>;

    // glue: DiagStorage method
    fn search_log<'a>(
        &'a self,
        addr: &'a str,
        req: DiagSearchLogRequest,
    ) -> KvFuture<'a, DiagLogStream>;

    /// Point-in-time snapshot of locks currently being resolved on this node's snapshot read paths
    /// (`client-go` `LockResolver.Resolving`, `#1264`).
    // glue: DiagStorage method (D12.15 P0)
    fn resolving_locks(&self) -> Vec<DiagResolvingLock> {
        Vec::new()
    }

    /// Checks whether `region_id` currently has a running `scatter-region` operator on PD
    /// (`client-go` `KVStore.CheckRegionInScattering`).
    // glue: DiagStorage method (D12.15 P0)
    fn check_region_in_scattering(&self, _region_id: u64) -> KvFuture<'_, bool> {
        Box::pin(async {
            Err(tidb_base::errors::new(
                "check_region_in_scattering not implemented",
            ))
        })
    }

    /// Loads all regions overlapping `[start_key, end_key)` (empty `end_key` = `+inf`) directly
    /// from PD, preserving full `peers` and `leader` metadata (`client-go`
    /// `RegionCache.LoadRegionsInKeyRange`).
    // glue: DiagStorage method (D12.15 P0)
    fn load_regions_with_leader<'a>(
        &'a self,
        _start_key: &'a [u8],
        _end_key: &'a [u8],
        _max_sleep_ms: u64,
    ) -> KvFuture<'a, Vec<DiagRegionWithLeader>> {
        Box::pin(async {
            Err(tidb_base::errors::new(
                "load_regions_with_leader not implemented",
            ))
        })
    }

    /// Locates the region containing `key`, preserving full `peers`, `leader`, and epoch metadata
    /// (`client-go` `RegionCache.LocateKey`, D03.2 S2a).
    // glue: DiagStorage method (D03.2 S2a)
    fn locate_region_by_key<'a>(&'a self, _key: &'a [u8]) -> KvFuture<'a, DiagRegionWithLeader> {
        Box::pin(async {
            Err(tidb_base::errors::new(
                "locate_region_by_key not implemented",
            ))
        })
    }

    /// Looks up a region by ID, preserving full `peers`, `leader`, and epoch metadata (`D03.2`
    /// `TikvHandlerTool.GetRegionsMeta`). Returns `Ok(None)` when the region does not exist.
    // glue: DiagStorage method (D03.2 S2a)
    fn get_region_with_leader_by_id(
        &self,
        _region_id: u64,
    ) -> KvFuture<'_, Option<DiagRegionWithLeader>> {
        Box::pin(async {
            Err(tidb_base::errors::new(
                "get_region_with_leader_by_id not implemented",
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::DiagHttpResponse;

    #[test]
    fn diag_http_response_status_text_matches_go_resp_status() {
        let fmt = |status: u16| {
            DiagHttpResponse {
                status,
                body: Vec::new(),
            }
            .status_text()
        };
        assert_eq!(fmt(200), "200 OK");
        assert_eq!(fmt(400), "400 Bad Request");
        assert_eq!(fmt(404), "404 Not Found");
        assert_eq!(fmt(500), "500 Internal Server Error");
        assert_eq!(fmt(503), "503 Service Unavailable");
        assert_eq!(fmt(599), "599");
    }
}
