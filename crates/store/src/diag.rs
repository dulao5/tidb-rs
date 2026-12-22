//! `DiagStorage` implementation for [`crate::driver::TikvStore`] backed by `client-rust`
//! [`tikv_client::DiagClient`] (`D12.13` `CSD1`,
//! `specs/D12.13-infoschema-reader/cluster-storage-diag-spec.md` §3.3).

use std::time::Duration;

use futures::StreamExt;
use tidb_base::{Error, errors};
use tidb_kv::diag::{
    DiagBackgroundSettings, DiagHttpResponse, DiagLockWaitEntry, DiagLogMessage, DiagLogStream,
    DiagPdMember, DiagPdMembers, DiagRegionInfo, DiagRegionPeer, DiagRegionWithLeader,
    DiagResolvingLock, DiagResourceGroup, DiagRunawayRule, DiagRunawaySettings, DiagRunawayWatch,
    DiagSearchLogRequest, DiagServerInfoItem, DiagStorage, DiagStoreLabel, DiagStoreMeta,
};
use tidb_kv::kv::KvFuture;
use tikv_client::proto::{diagnosticspb, kvrpcpb, metapb, pdpb, resource_manager};

use crate::driver::TikvStore;
use crate::driver::error::to_tidb_err;

fn map_client_err(err: tikv_client::Error) -> Error {
    to_tidb_err(err.into())
}

// glue: raw client-go RegionCache.LoadRegionsInKeyRange error parity (no ToTiDBErr, D12.15 P1)
fn map_load_regions_err(err: tikv_client::Error) -> Error {
    match err {
        tikv_client::Error::BackoffExhausted {
            kind: tikv_client::metrics::BackoffType::PdRpc,
            ..
        } => errors::new(""),
        other => errors::new(other.to_string()),
    }
}

fn convert_store(s: metapb::Store) -> DiagStoreMeta {
    DiagStoreMeta {
        id: s.id,
        address: s.address,
        status_address: s.status_address,
        peer_address: s.peer_address,
        state: s.state,
        node_state: s.node_state,
        version: s.version,
        git_hash: s.git_hash,
        start_timestamp: s.start_timestamp,
        deploy_path: s.deploy_path,
        labels: s
            .labels
            .into_iter()
            .map(|l| DiagStoreLabel {
                key: l.key,
                value: l.value,
            })
            .collect(),
    }
}

fn convert_member(m: pdpb::Member) -> DiagPdMember {
    DiagPdMember {
        name: m.name,
        member_id: m.member_id,
        client_urls: m.client_urls,
        peer_urls: m.peer_urls,
        deploy_path: m.deploy_path,
        binary_version: m.binary_version,
        git_hash: m.git_hash,
    }
}

fn convert_resource_group(g: resource_manager::ResourceGroup) -> DiagResourceGroup {
    let (fill_rate, burst_limit) = g
        .r_u_settings
        .and_then(|ru| ru.r_u)
        .and_then(|tb| tb.settings)
        .map_or((0, 0), |s| (s.fill_rate, s.burst_limit));
    let runaway_settings = g.runaway_settings.map(|rs| DiagRunawaySettings {
        rule: rs.rule.map(|r| DiagRunawayRule {
            exec_elapsed_time_ms: r.exec_elapsed_time_ms,
            processed_keys: r.processed_keys,
            request_unit: r.request_unit,
        }),
        action: rs.action,
        watch: rs.watch.map(|w| DiagRunawayWatch {
            tp: w.r#type,
            lasting_duration_ms: w.lasting_duration_ms,
        }),
        switch_group_name: rs.switch_group_name,
    });
    let background_settings = g.background_settings.map(|bg| DiagBackgroundSettings {
        job_types: bg.job_types,
        utilization_limit: bg.utilization_limit,
    });
    DiagResourceGroup {
        name: g.name,
        mode: g.mode,
        fill_rate,
        burst_limit,
        priority: g.priority,
        runaway_settings,
        background_settings,
    }
}

impl DiagStorage for TikvStore {
    // glue: DiagStorage -> client-rust DiagClient::get_all_stores
    fn get_all_stores(&self, exclude_tombstone: bool) -> KvFuture<'_, Vec<DiagStoreMeta>> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let stores = diag
                .get_all_stores(exclude_tombstone)
                .await
                .map_err(map_client_err)?;
            Ok(stores.into_iter().map(convert_store).collect())
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::get_cached_tikv_stores
    fn get_cached_tikv_stores(&self) -> KvFuture<'_, Vec<DiagStoreMeta>> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let stores = diag.get_cached_tikv_stores().await;
            Ok(stores.into_iter().map(convert_store).collect())
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::get_store
    fn get_store(&self, store_id: u64) -> KvFuture<'_, DiagStoreMeta> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let store = diag.get_store(store_id).await.map_err(map_client_err)?;
            Ok(convert_store(store))
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::get_region_by_id
    fn get_region_by_id(&self, region_id: u64) -> KvFuture<'_, Option<DiagRegionInfo>> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let region = diag
                .get_region_by_id(region_id)
                .await
                .map_err(map_client_err)?;
            Ok(region.map(|r| DiagRegionInfo {
                id: r.region.id,
                start_key: r.region.start_key.clone(),
                end_key: r.region.end_key.clone(),
                leader_store_id: r.leader.as_ref().map(|p| p.store_id),
            }))
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::get_members
    fn get_members(&self) -> KvFuture<'_, DiagPdMembers> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let resp = diag.get_members().await.map_err(map_client_err)?;
            Ok(DiagPdMembers {
                members: resp.members.into_iter().map(convert_member).collect(),
                leader: resp.leader.map(convert_member),
            })
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::pd_http_urls
    fn pd_http_urls(&self) -> KvFuture<'_, Vec<String>> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move { Ok(diag.pd_http_urls().await) })
    }

    // glue: DiagStorage -> client-rust DiagClient::pd_http_get
    fn pd_http_get<'a>(
        &'a self,
        path: &'a str,
        headers: &'a [(&'a str, &'a str)],
        body: Option<&'a [u8]>,
        timeout: Duration,
    ) -> KvFuture<'a, DiagHttpResponse> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let (status, body) = diag
                .pd_http_get(path, headers, body, timeout)
                .await
                .map_err(map_client_err)?;
            Ok(DiagHttpResponse { status, body })
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::http_get_node
    fn http_get_node<'a>(
        &'a self,
        addr: &'a str,
        path: &'a str,
        headers: &'a [(&'a str, &'a str)],
        body: Option<&'a [u8]>,
        timeout: Duration,
    ) -> KvFuture<'a, DiagHttpResponse> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let (status, body) = diag
                .http_get_node(addr, path, headers, body, timeout)
                .await
                .map_err(map_client_err)?;
            Ok(DiagHttpResponse { status, body })
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::list_resource_groups
    fn list_resource_groups(&self) -> KvFuture<'_, Vec<DiagResourceGroup>> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let groups = diag.list_resource_groups().await.map_err(map_client_err)?;
            Ok(groups.into_iter().map(convert_resource_group).collect())
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::get_lock_wait_info
    fn get_lock_wait_info<'a>(
        &'a self,
        store_addr: &'a str,
        timeout: Duration,
    ) -> KvFuture<'a, Vec<DiagLockWaitEntry>> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let resp = diag
                .get_lock_wait_info(store_addr, timeout)
                .await
                .map_err(map_client_err)?;
            if !resp.error.is_empty() {
                return Err(errors::new(resp.error));
            }
            Ok(resp
                .entries
                .into_iter()
                .map(|e| DiagLockWaitEntry {
                    txn: e.txn,
                    wait_for_txn: e.wait_for_txn,
                    key_hash: e.key_hash,
                    key: e.key,
                    resource_group_tag: e.resource_group_tag,
                    wait_time: e.wait_time,
                })
                .collect())
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::get_ti_flash_system_table
    fn get_ti_flash_system_table<'a>(
        &'a self,
        store_addr: &'a str,
        sql: &'a str,
        timeout: Duration,
    ) -> KvFuture<'a, Vec<u8>> {
        let diag = self.kv_store().client().diag_client();
        let sql = sql.to_owned();
        Box::pin(async move {
            let resp = diag
                .get_ti_flash_system_table(
                    store_addr,
                    kvrpcpb::TiFlashSystemTableRequest { sql },
                    timeout,
                )
                .await
                .map_err(map_client_err)?;
            Ok(resp.data)
        })
    }

    // glue: DiagStorage -> cached DiagClient::connect_grpc + DiagnosticsClient::server_info
    fn fetch_server_info<'a>(
        &'a self,
        addr: &'a str,
        info_tp: i32,
        timeout: Duration,
    ) -> KvFuture<'a, Vec<DiagServerInfoItem>> {
        let copr_store = std::sync::Arc::clone(self.copr_client_store());
        Box::pin(async move {
            let deadline = tokio::time::Instant::now() + timeout;
            let ch = tokio::time::timeout(timeout, copr_store.connect_grpc_cached(addr))
                .await
                .map_err(|_| errors::new(format!("connect to {addr} timed out after {timeout:?}")))?
                .map_err(|e| map_client_err(*e))?;
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let mut client = diagnosticspb::diagnostics_client::DiagnosticsClient::new(ch);
            let mut req = tonic::Request::new(diagnosticspb::ServerInfoRequest { tp: info_tp });
            req.set_timeout(remaining);
            let resp = match client.server_info(req).await {
                Ok(resp) => resp.into_inner(),
                Err(status) => {
                    if status.code() != tonic::Code::DeadlineExceeded {
                        copr_store.evict_grpc_channel(addr).await;
                    }
                    return Err(errors::new(status.to_string()));
                }
            };
            Ok(resp
                .items
                .into_iter()
                .map(|item| DiagServerInfoItem {
                    tp: item.tp,
                    name: item.name,
                    pairs: item.pairs.into_iter().map(|p| (p.key, p.value)).collect(),
                })
                .collect())
        })
    }

    // glue: DiagStorage -> cached DiagClient::connect_grpc + DiagnosticsClient::search_log
    fn search_log<'a>(
        &'a self,
        addr: &'a str,
        req: DiagSearchLogRequest,
    ) -> KvFuture<'a, DiagLogStream> {
        let copr_store = std::sync::Arc::clone(self.copr_client_store());
        Box::pin(async move {
            let ch = copr_store
                .connect_grpc_cached(addr)
                .await
                .map_err(|e| map_client_err(*e))?;
            let mut client = diagnosticspb::diagnostics_client::DiagnosticsClient::new(ch);
            let pb_req = diagnosticspb::SearchLogRequest {
                start_time: req.start_time,
                end_time: req.end_time,
                levels: req.levels,
                patterns: req.patterns,
                target: req.target,
            };
            let stream = match client.search_log(tonic::Request::new(pb_req)).await {
                Ok(resp) => resp.into_inner(),
                Err(status) => {
                    if status.code() != tonic::Code::DeadlineExceeded {
                        copr_store.evict_grpc_channel(addr).await;
                    }
                    return Err(errors::new(status.to_string()));
                }
            };
            let mapped = stream.map(|res| {
                res.map(|batch| {
                    batch
                        .messages
                        .into_iter()
                        .map(|m| DiagLogMessage {
                            time: m.time,
                            level: m.level,
                            message: m.message,
                        })
                        .collect()
                })
                .map_err(|s| errors::new(s.to_string()))
            });
            Ok(mapped.boxed())
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::resolving_locks (D12.15 P0, #1264)
    fn resolving_locks(&self) -> Vec<DiagResolvingLock> {
        self.kv_store()
            .client()
            .diag_client()
            .resolving_locks()
            .into_iter()
            .map(|l| DiagResolvingLock {
                txn_id: l.txn_id,
                lock_txn_id: l.lock_txn_id,
                key: l.key,
                primary: l.primary,
            })
            .collect()
    }

    // glue: DiagStorage -> client-rust DiagClient::check_region_in_scattering (D12.15 P0)
    fn check_region_in_scattering(&self, region_id: u64) -> KvFuture<'_, bool> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            diag.check_region_in_scattering(region_id)
                .await
                .map_err(map_client_err)
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::load_regions_in_key_range (D12.15 P0)
    fn load_regions_with_leader<'a>(
        &'a self,
        start_key: &'a [u8],
        end_key: &'a [u8],
        max_sleep_ms: u64,
    ) -> KvFuture<'a, Vec<DiagRegionWithLeader>> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let regions = diag
                .load_regions_in_key_range(start_key, end_key, max_sleep_ms)
                .await
                .map_err(map_load_regions_err)?;
            Ok(regions
                .into_iter()
                .map(region_with_leader_to_diag)
                .collect())
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::locate_key (D03.2 S2a)
    fn locate_region_by_key<'a>(&'a self, key: &'a [u8]) -> KvFuture<'a, DiagRegionWithLeader> {
        let diag = self.kv_store().client().diag_client();
        let key = key.to_vec();
        Box::pin(async move {
            let region = diag.locate_key(&key).await.map_err(map_client_err)?;
            Ok(region_with_leader_to_diag(region))
        })
    }

    // glue: DiagStorage -> client-rust DiagClient::get_region_by_id with full leader/peers (D03.2 S2a)
    fn get_region_with_leader_by_id(
        &self,
        region_id: u64,
    ) -> KvFuture<'_, Option<DiagRegionWithLeader>> {
        let diag = self.kv_store().client().diag_client();
        Box::pin(async move {
            let region = diag
                .get_region_by_id(region_id)
                .await
                .map_err(map_client_err)?;
            Ok(region.map(region_with_leader_to_diag))
        })
    }
}

fn region_with_leader_to_diag(r: tikv_client::RegionWithLeader) -> DiagRegionWithLeader {
    let (conf_ver, version) = r
        .region
        .region_epoch
        .as_ref()
        .map_or((0, 0), |e| (e.conf_ver, e.version));
    let peers = r
        .region
        .peers
        .iter()
        .map(|p| DiagRegionPeer {
            id: p.id,
            store_id: p.store_id,
            role: p.role,
            is_witness: p.is_witness,
        })
        .collect();
    let leader = r.leader.map(|p| DiagRegionPeer {
        id: p.id,
        store_id: p.store_id,
        role: p.role,
        is_witness: p.is_witness,
    });
    DiagRegionWithLeader {
        id: r.region.id,
        start_key: r.region.start_key.clone(),
        end_key: r.region.end_key.clone(),
        conf_ver,
        version,
        peers,
        leader,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::{mysql, terror};
    use tikv_client::metrics::BackoffType;

    #[test]
    fn load_regions_pd_timeout_maps_to_mysql_1105_empty_msg() {
        let pd_timeout = tikv_client::Error::BackoffExhausted {
            kind: BackoffType::PdRpc,
            last: Box::new(tikv_client::Error::PdClientError(
                "deadline exceeded".to_owned(),
            )),
        };
        let err = map_load_regions_err(pd_timeout);
        let sql_err = terror::to_sql_error(&err);
        assert_eq!(sql_err.code, mysql::ErrUnknown);
        assert_eq!(sql_err.state, "HY000");
        assert_eq!(sql_err.message, b"");

        let other = map_load_regions_err(tikv_client::Error::PdClientError("pd down".to_owned()));
        let other_sql = terror::to_sql_error(&other);
        assert_eq!(other_sql.code, mysql::ErrUnknown);
        assert!(
            String::from_utf8_lossy(&other_sql.message).contains("pd down"),
            "unexpected message: {:?}",
            String::from_utf8_lossy(&other_sql.message)
        );
    }
}
