//! go-file: pkg/store/helper/helper.go
//! go-file: pkg/domain/infosync/region.go
//! go-file: pkg/domain/infosync/placement_manager.go
//! go-file: pkg/domain/affinity/interface.go
//!
//! TiKV MVCC helper (`NewHelper`, `Helper.GetMvccByEncodedKey`, and
//! `Helper.GetMvccByEncodedKeyWithTS`, D07.1 Part 2b + D08.9 MISC5b-2) and pure key-range /
//! region-to-table mapping helpers (`D12.13` `CSD1`).
//!
//! Region routing, `RegionMiss` retries, single-lock resolution (`ForRead = false, Lite = true`),
//! and low-resolution TSO caching are provided by `dulao5/client-rust` (`ADR 0008`, `CR-PR2`).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use tidb_base::gostd::url::query_escape;
use tidb_base::{Error, errors, redact};
use tidb_codec::bytes::{decode_bytes, encode_bytes};
use tidb_infoschema::InfoSchemaV2;
use tidb_infoschema::infoschema_v2::Ctx;
use tidb_infoschema::metadef::is_mem_db;
use tidb_kv::diag::DiagStorage;
use tidb_kv::kv::{
    MvccGetByKeyResponse, MvccInfo, MvccInfoDetail, MvccKV, MvccLockDetail, MvccValueDetail,
    MvccWrite, MvccWriteDetail, MvccWriteType, Storage,
};
use tidb_model::{DBInfo, IndexInfo, PartitionDefinition, TableInfo};
use tidb_tablecodec::tablecodec::{
    decode_index_key, decode_key_head, decode_record_key, decode_table_id, encode_table_prefix,
    gen_table_record_prefix, get_table_handle_key_range, get_table_index_key_range,
};
use tikv_client::metrics::BackoffType;
use tikv_client::proto::kvrpcpb;
use tikv_client::{Backoff, TimestampExt};

use super::TikvStore;
use super::error::to_tidb_err;
use super::tikv::KVStore;

/// `HotRead` / `HotWrite` constants (`pkg/store/helper/helper.go:300-303`).
pub const HOT_READ: &str = "read";
pub const HOT_WRITE: &str = "write";

/// `RegionMetric` stores hot region traffic metrics (`pkg/store/helper/helper.go`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RegionMetric {
    pub flow_bytes: u64,
    pub max_hot_degree: i64,
    pub count: i64,
}

/// `HotTableIndex` contains a hot region and its resolved table/index info (`helper.go:372-380`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HotTableIndex {
    pub region_id: u64,
    pub region_metric: Option<RegionMetric>,
    pub db_name: String,
    pub table_name: String,
    pub table_id: i64,
    pub index_name: String,
    pub index_id: i64,
}

/// MaxBackoffTimeoutForMvccGet is a derived value from previous implementation possible
/// experiencing value 5000ms (`pkg/store/helper/helper.go:113`).
pub const MAX_BACKOFF_TIMEOUT_FOR_MVCC_GET: u64 = 5000;

/// Internal L3 seam over `client-rust` (`TransactionClient`) so [`Helper`] can be unit-tested
/// with a mock TiKV/PD double without a live cluster.
trait MvccBackend: Send + Sync {
    // glue: internal MvccBackend seam for Helper
    fn mvcc_get_by_key<'a>(
        &'a self,
        encoded_key: Vec<u8>,
        retry_backoff: Backoff,
    ) -> BoxFuture<'a, Result<kvrpcpb::MvccGetByKeyResponse, tikv_client::Error>>;

    // glue: internal MvccBackend seam for Helper
    fn low_resolution_ts_or_refresh(&self) -> BoxFuture<'_, Result<u64, tikv_client::Error>>;

    // glue: internal MvccBackend seam for Helper
    fn resolve_lock_info<'a>(
        &'a self,
        lock: kvrpcpb::LockInfo,
        caller_start_ts: u64,
        for_read: bool,
        backoff: Backoff,
    ) -> BoxFuture<'a, Result<u64, tikv_client::Error>>;

    // glue: internal MvccBackend seam for Helper.GetMvccByStartTs (D03.2 S2a)
    fn mvcc_get_by_start_ts_in_region<'a>(
        &'a self,
        key: Vec<u8>,
        start_ts: u64,
        retry_backoff: Backoff,
    ) -> BoxFuture<
        'a,
        Result<
            (
                tikv_client::RegionWithLeader,
                kvrpcpb::MvccGetByStartTsResponse,
            ),
            tikv_client::Error,
        >,
    >;
}

impl MvccBackend for KVStore {
    // go-l3: ADR-0008 client-rust TransactionClient::mvcc_get_by_key
    fn mvcc_get_by_key<'a>(
        &'a self,
        encoded_key: Vec<u8>,
        retry_backoff: Backoff,
    ) -> BoxFuture<'a, Result<kvrpcpb::MvccGetByKeyResponse, tikv_client::Error>> {
        Box::pin(async move {
            self.client()
                .mvcc_get_by_key(encoded_key, retry_backoff)
                .await
        })
    }

    // go-l3: ADR-0008 client-rust TransactionClient::low_resolution_ts_or_refresh
    fn low_resolution_ts_or_refresh(&self) -> BoxFuture<'_, Result<u64, tikv_client::Error>> {
        Box::pin(async move {
            Ok(self
                .client()
                .low_resolution_ts_or_refresh()
                .await?
                .version())
        })
    }

    // go-l3: ADR-0008 client-rust TransactionClient::resolve_lock_info
    fn resolve_lock_info<'a>(
        &'a self,
        lock: kvrpcpb::LockInfo,
        caller_start_ts: u64,
        for_read: bool,
        backoff: Backoff,
    ) -> BoxFuture<'a, Result<u64, tikv_client::Error>> {
        Box::pin(async move {
            self.client()
                .resolve_lock_info(lock, caller_start_ts, for_read, backoff)
                .await
        })
    }

    // go-l3: ADR-0008 client-rust TransactionClient::mvcc_get_by_start_ts_in_region (D03.2 S2a)
    fn mvcc_get_by_start_ts_in_region<'a>(
        &'a self,
        key: Vec<u8>,
        start_ts: u64,
        retry_backoff: Backoff,
    ) -> BoxFuture<
        'a,
        Result<
            (
                tikv_client::RegionWithLeader,
                kvrpcpb::MvccGetByStartTsResponse,
            ),
            tikv_client::Error,
        >,
    > {
        Box::pin(async move {
            self.client()
                .mvcc_get_by_start_ts_in_region(&key, start_ts, retry_backoff)
                .await
        })
    }
}

/// Default timeout for PD HTTP diagnostic requests (`pd/client/http` default 30s).
pub const DEFAULT_PD_HTTP_TIMEOUT: Duration = Duration::from_secs(30);

/// Helper is a middleware to get MVCC and PD diagnostic information from TiKV (`pkg/store/helper/helper.go`).
pub struct Helper {
    backend: Option<Arc<dyn MvccBackend>>,
    storage: Option<Arc<dyn Storage>>,
    max_backoff_ms: u64,
}

/// NewHelper gets a Helper from Storage.
// go: NewHelper L2 (wraps TikvStore's client-rust KVStore instead of Go Storage and RegionCache; ADR 0008)
pub fn new_helper(store: &TikvStore) -> Helper {
    Helper {
        backend: Some(Arc::clone(store.kv_store()) as Arc<dyn MvccBackend>),
        storage: None,
        max_backoff_ms: MAX_BACKOFF_TIMEOUT_FOR_MVCC_GET,
    }
}

impl Helper {
    /// Creates a [`Helper`] backed by a generic [`Storage`] for PD HTTP diagnostic queries
    /// (`TryGetPDHTTPClient`, `GetPDAddr`) and pure key-range/schema helpers.
    // glue: Storage-backed Helper constructor for D12.13 CSD2a+ retrievers
    pub fn from_storage(store: Arc<dyn Storage>) -> Self {
        Self {
            backend: None,
            storage: Some(store),
            max_backoff_ms: MAX_BACKOFF_TIMEOUT_FOR_MVCC_GET,
        }
    }

    /// Creates a [`Helper`] without a live TiKV MVCC backend for pure key-range and schema
    /// mapping operations (`FilterMemDBs`, `GetTablesInfoWithKeyRange`, `ParseRegionsTableInfos`,
    /// `GetRegionsTableInfo`, `FindTableIndexOfRegion`).
    // glue: stateless Helper constructor for pure key-range helpers (D12.13 CSD1)
    pub fn stateless() -> Self {
        Self {
            backend: None,
            storage: None,
            max_backoff_ms: MAX_BACKOFF_TIMEOUT_FOR_MVCC_GET,
        }
    }

    #[cfg(test)]
    fn with_backend(backend: Arc<dyn MvccBackend>) -> Self {
        Self {
            backend: Some(backend),
            storage: None,
            max_backoff_ms: MAX_BACKOFF_TIMEOUT_FOR_MVCC_GET,
        }
    }

    #[cfg(test)]
    fn with_backend_and_budget(backend: Arc<dyn MvccBackend>, max_backoff_ms: u64) -> Self {
        Self {
            backend: Some(backend),
            storage: None,
            max_backoff_ms,
        }
    }

    /// TryGetPDHTTPClient gets the PD HTTP diagnostic client from the underlying storage.
    // go: Helper.TryGetPDHTTPClient L2 (wraps Storage::diag_storage instead of Go pd/client/http)
    pub fn try_get_pd_http_client(&self) -> Result<PdHttpHelperClient<'_>, Error> {
        let diag = self
            .storage
            .as_deref()
            .and_then(Storage::diag_storage)
            .ok_or_else(|| errors::new("pd http client unavailable"))?;
        Ok(PdHttpHelperClient {
            diag,
            caller_id: "tidb-store-helper",
            timeout: DEFAULT_PD_HTTP_TIMEOUT,
        })
    }

    /// GetPDAddr returns the PD HTTP addresses from the underlying storage.
    // go: Helper.GetPDAddr L2 (reads DiagStorage::pd_http_urls instead of Go kv.EtcdBackend.EtcdAddrs)
    pub async fn get_pd_addr(&self) -> Result<Vec<String>, Error> {
        let Some(diag) = self.storage.as_deref().and_then(Storage::diag_storage) else {
            return Err(errors::new("not implemented"));
        };
        let pd_addrs = diag.pd_http_urls().await?;
        if pd_addrs.is_empty() {
            return Err(errors::new("pd unavailable"));
        }
        Ok(pd_addrs)
    }

    /// GetPDRegionStats gets the RegionStats by tableID from PD via HTTP API
    /// (`pkg/store/helper/helper.go:806-824`).
    // go: Helper.GetPDRegionStats L1
    pub async fn get_pd_region_stats(
        &self,
        table_id: i64,
        no_index_stats: bool,
    ) -> Result<PdRegionStats, Error> {
        let pd_cli = self.try_get_pd_http_client()?;
        let start_key = if no_index_stats {
            gen_table_record_prefix(table_id)
        } else {
            encode_table_prefix(table_id)
        };
        let end_key = start_key.prefix_next();
        let mut enc_start = Vec::new();
        encode_bytes(&mut enc_start, &start_key);
        let mut enc_end = Vec::new();
        encode_bytes(&mut enc_end, &end_key);
        pd_cli
            .get_region_status_by_key_range(&enc_start, &enc_end, false)
            .await
    }

    /// GetMvccByEncodedKeyWithTS gets the MVCC value by the specific encoded key; if a lock is
    /// encountered and `start_ts > 0`, the lock is resolved with `ForRead = false, Lite = true`
    /// and the MVCC lookup is retried within [`MAX_BACKOFF_TIMEOUT_FOR_MVCC_GET`] (5000ms).
    // go: Helper.GetMvccByEncodedKeyWithTS L2 (client-rust encapsulates region lookup and lock resolution; ADR 0008)
    pub async fn get_mvcc_by_encoded_key_with_ts(
        &self,
        encoded_key: &[u8],
        start_ts: u64,
    ) -> Result<kvrpcpb::MvccGetByKeyResponse, Error> {
        let backend = self
            .backend
            .as_deref()
            .ok_or_else(|| errors::new("Helper has no TiKV MVCC backend"))?;
        let mut bo = Backoff::time_budget(self.max_backoff_ms).start();
        if start_ts > 0 {
            bo = bo.with_txn_start_ts(start_ts);
        }

        loop {
            let mvcc_resp = match backend
                .mvcc_get_by_key(encoded_key.to_vec(), bo.clone())
                .await
            {
                Ok(resp) => resp,
                Err(err) => {
                    let tidb_err = to_tidb_err(err.into());
                    let encode_key = redact::key(encoded_key);
                    tidb_base::log_warn!(
                        "get MVCC by encoded key failed",
                        "encodeKey" => &encode_key,
                        "error" => &tidb_err,
                    );
                    return Err(tidb_err);
                }
            };

            if let Some(region_err) = mvcc_resp.region_error {
                let err = tikv_client::Error::StringError(format!("{region_err:?}"));
                if let Err(err) = bo.backoff(BackoffType::RegionMiss, err).await {
                    return Err(to_tidb_err(err.into()));
                }
                continue;
            }

            if !mvcc_resp.error.is_empty() {
                let err_msg = mvcc_resp.error;
                let encode_key = redact::key(encoded_key);
                tidb_base::log_warn!(
                    "get MVCC by encoded key failed",
                    "encodeKey" => &encode_key,
                    "error" => &err_msg,
                );
                return Err(errors::new(err_msg));
            }

            let Some(info) = mvcc_resp.info.as_ref() else {
                let err_msg = "Invalid mvcc response result, the info field is nil";
                let encode_key = redact::key(encoded_key);
                tidb_base::log_warn!(
                    err_msg,
                    "encodeKey" => &encode_key,
                );
                return Err(errors::new(err_msg));
            };

            // Try to resolve the lock and retry mvcc get again if the input startTS is a valid value.
            if start_ts > 0
                && let Some(lock_info) = info.lock.as_ref()
            {
                let latest_ts = match backend.low_resolution_ts_or_refresh().await {
                    Ok(ts) => ts,
                    Err(err) => {
                        let tidb_err = to_tidb_err(err.into());
                        tidb_base::log_warn!("Failed to get latest ts", "error" => &tidb_err);
                        return Err(tidb_err);
                    }
                };
                if start_ts > latest_ts {
                    let err_msg = format!(
                        "Snapshot ts={start_ts} is larger than latest allocated ts={latest_ts}, lock could not be resolved"
                    );
                    tidb_base::log_warn!(&err_msg);
                    return Err(errors::new(err_msg));
                }

                // go-pitfall: when API v2 keyspace is enabled, MvccGetByKey returns a physical
                // prefixed lock.primary that resolve_lock_info would re-encode (matching Go
                // codec_v2 decoding only RegionError); tidb-rs does not configure keyspace yet.
                let lock = kvrpcpb::LockInfo {
                    key: encoded_key.to_vec(),
                    primary_lock: lock_info.primary.clone(),
                    lock_version: lock_info.start_ts,
                    lock_ttl: lock_info.ttl,
                    txn_size: lock_info.txn_size,
                    lock_type: lock_info.r#type,
                    use_async_commit: lock_info.use_async_commit,
                    lock_for_update_ts: lock_info.for_update_ts,
                    secondaries: lock_info.secondaries.clone(),
                    ..Default::default()
                };

                // Disable for_read (`ForRead = false, Lite = true`) to avoid async resolve.
                let ms_before_expired = backend
                    .resolve_lock_info(lock.clone(), start_ts, false, bo.clone())
                    .await
                    .map_err(|err| to_tidb_err(err.into()))?;
                if ms_before_expired > 0 {
                    let err = tikv_client::Error::StringError(format!(
                        "resolve lock fails lock: key={} primary={} txn_id={} ttl={}",
                        redact::key(&lock.key),
                        redact::key(&lock.primary_lock),
                        lock.lock_version,
                        lock.lock_ttl,
                    ));
                    if let Err(err) = bo
                        .backoff_with_max_sleep_txn_lock_fast(ms_before_expired, err)
                        .await
                    {
                        return Err(to_tidb_err(err.into()));
                    }
                }
                continue;
            }

            return Ok(mvcc_resp);
        }
    }

    /// GetMvccByEncodedKey gets the MVCC value by the specific encoded key without lock resolution.
    // go: Helper.GetMvccByEncodedKey L1
    pub async fn get_mvcc_by_encoded_key(
        &self,
        encoded_key: &[u8],
    ) -> Result<kvrpcpb::MvccGetByKeyResponse, Error> {
        self.get_mvcc_by_encoded_key_with_ts(encoded_key, 0).await
    }

    /// GetMvccByStartTs gets MVCC info by `start_ts` across regions overlapping
    /// `[start_key, end_key)` (`end_key.is_empty()` scans to `+inf`), using `CommandPri::Low`
    /// and a 5000ms backoff budget (`pkg/store/helper/helper.go:228-290`, D03.2 S2a).
    // go: Helper.GetMvccByStartTs L2 (client-rust encapsulates LocateKey + CommandPri::Low + bounded RegionError backoff; ADR 0008)
    pub async fn get_mvcc_by_start_ts(
        &self,
        start_ts: u64,
        mut start_key: Vec<u8>,
        end_key: Vec<u8>,
    ) -> Result<Option<MvccKV>, Error> {
        let backend = self
            .backend
            .as_deref()
            .ok_or_else(|| errors::new("Helper has no TiKV MVCC backend"))?;
        let mut bo = Backoff::time_budget(self.max_backoff_ms).start();

        loop {
            let (cur_region, data) = match backend
                .mvcc_get_by_start_ts_in_region(start_key.clone(), start_ts, bo.clone())
                .await
            {
                Ok(pair) => pair,
                Err(err) => {
                    let tidb_err = to_tidb_err(err.into());
                    let key_str = redact::key(&start_key);
                    tidb_base::log_error!(
                        "get MVCC by startTS failed",
                        "txnStartTS" => start_ts,
                        "startKey" => &key_str,
                        "error" => &tidb_err,
                    );
                    return Err(tidb_err);
                }
            };

            if let Some(region_err) = data.region_error {
                let err_str = format!("{region_err:?}");
                let key_str = redact::key(&start_key);
                tidb_base::log_warn!(
                    "get MVCC by startTS failed",
                    "txnStartTS" => start_ts,
                    "startKey" => &key_str,
                    "error" => &err_str,
                );
                let err = tikv_client::Error::StringError(err_str);
                if let Err(err) = bo.backoff(BackoffType::RegionMiss, err).await {
                    return Err(to_tidb_err(err.into()));
                }
                continue;
            }

            if !data.error.is_empty() {
                let err_msg = data.error;
                let key_str = redact::key(&start_key);
                tidb_base::log_error!(
                    "get MVCC by startTS failed",
                    "txnStartTS" => start_ts,
                    "startKey" => &key_str,
                    "error" => &err_msg,
                );
                return Err(errors::new(err_msg));
            }

            if !data.key.is_empty() {
                let hex_key = encode_upper_hex(&data.key);
                let resp = kvrpcpb::MvccGetByKeyResponse {
                    info: data.info,
                    region_error: data.region_error,
                    error: data.error,
                };
                return Ok(Some(MvccKV {
                    key: hex_key,
                    region_id: cur_region.id(),
                    value: project_mvcc_response(resp),
                }));
            }

            let reg_start = cur_region.region.start_key.as_slice();
            let reg_end = cur_region.region.end_key.as_slice();
            let contains_end = !end_key.is_empty()
                && reg_start <= end_key.as_slice()
                && (reg_end.is_empty() || end_key.as_slice() < reg_end);
            if contains_end || reg_end.is_empty() {
                return Ok(None);
            }
            start_key = reg_end.to_vec();
        }
    }

    /// ScrapeHotInfo gets the needed hot region information for `"read"` or `"write"`.
    // go: Helper.ScrapeHotInfo L2 (async PD HTTP + DiagStorage::get_region_by_id)
    pub async fn scrape_hot_info(
        &self,
        rw: &str,
        is: &InfoSchemaV2,
        filter: Option<DbFilter<'_>>,
    ) -> Result<Vec<HotTableIndex>, Error> {
        let region_metrics = self.fetch_hot_region(rw).await?;
        self.fetch_region_table_index(&region_metrics, is, filter)
            .await
    }

    /// FetchHotRegion fetches the hot region information from PD's HTTP API.
    // go: Helper.FetchHotRegion L2 ([M-MAPORDER] returns BTreeMap<u64, RegionMetric> for deterministic ordering)
    pub async fn fetch_hot_region(&self, rw: &str) -> Result<BTreeMap<u64, RegionMetric>, Error> {
        let pd_cli = self.try_get_pd_http_client()?;
        let region_resp = match rw {
            HOT_READ => pd_cli.get_hot_read_regions().await?,
            HOT_WRITE => pd_cli.get_hot_write_regions().await?,
            _ => PdStoreHotPeersInfos::default(),
        };
        let mut metric = BTreeMap::new();
        for hot_regions in region_resp.as_leader.values().flatten() {
            for region in &hot_regions.stats {
                metric.insert(
                    region.region_id,
                    RegionMetric {
                        flow_bytes: region.byte_rate as u64,
                        max_hot_degree: region.hot_degree,
                        count: 0,
                    },
                );
            }
        }
        Ok(metric)
    }

    /// FetchRegionTableIndex maps raw hot region metrics to table/index info.
    // go: Helper.FetchRegionTableIndex L2 (locates regions via DiagStorage::get_region_by_id and decodes memcomparable region bounds)
    pub async fn fetch_region_table_index(
        &self,
        metrics: &BTreeMap<u64, RegionMetric>,
        is: &InfoSchemaV2,
        _filter: Option<DbFilter<'_>>,
    ) -> Result<Vec<HotTableIndex>, Error> {
        let Some(diag) = self.storage.as_deref().and_then(Storage::diag_storage) else {
            return Err(errors::new(
                "Information about hot region can be gotten only when the storage is TiKV",
            ));
        };
        let mut hot_tables = Vec::with_capacity(metrics.len());
        for (&region_id, region_metric) in metrics {
            let mut t = HotTableIndex {
                region_id,
                region_metric: Some(region_metric.clone()),
                ..HotTableIndex::default()
            };
            let region = match diag.get_region_by_id(region_id).await {
                Ok(Some(r)) => r,
                Ok(None) => {
                    let err = errors::new(format!("region {region_id} is not found"));
                    tidb_base::log_error!("locate region failed", "error" => &err);
                    continue;
                }
                Err(err) => {
                    tidb_base::log_error!("locate region failed", "error" => &err);
                    continue;
                }
            };
            // PD metapb.Region stores memcomparable-encoded keys; Go RegionCache.LocateRegionByID
            // calls codec.DecodeBytes before constructing KeyLocation.
            let decode_bound = |raw: &[u8]| -> Vec<u8> {
                if raw.is_empty() {
                    Vec::new()
                } else if let Ok((_, bs)) = decode_bytes(raw, None) {
                    bs
                } else {
                    raw.to_vec()
                }
            };
            let start_key = decode_bound(&region.start_key);
            let end_key = decode_bound(&region.end_key);
            let mut hot_range = new_region_frame_range(&start_key, &end_key)?;
            if let Some(f) = self.find_table_index_of_region(is, &mut hot_range).await {
                t.db_name = f.db_name;
                t.table_name = f.table_name;
                t.table_id = f.table_id;
                t.index_name = f.index_name;
                t.index_id = f.index_id;
            }
            hot_tables.push(t);
        }
        Ok(hot_tables)
    }

    /// FindTableIndexOfRegion finds what table or index is involved in this hot region.
    // go: Helper.FindTableIndexOfRegion L2 (takes RegionFrameMatcher seam for D03.2 RegionFrameRange; InfoSchemaV2::schema_table_infos is async)
    pub async fn find_table_index_of_region<R: RegionFrameMatcher + ?Sized>(
        &self,
        is: &InfoSchemaV2,
        hot_range: &mut R,
    ) -> Option<FrameItem> {
        for db_info in is.all_schemas() {
            let tbl_infos = match is
                .schema_table_infos(Ctx::background(), &db_info.name)
                .await
            {
                Ok(t) => t.unwrap_or_default(),
                Err(err) => {
                    tidb_base::log_warn!(
                        "schema_table_infos failed in find_table_index_of_region",
                        "db" => &db_info.name.o,
                        "error" => &err,
                    );
                    Vec::new()
                }
            };
            for tbl in &tbl_infos {
                if let Some(f) = find_range_in_table(hot_range, &db_info, tbl) {
                    return Some(f);
                }
            }
        }
        None
    }

    /// FilterMemDBs filters memory databases in the input schemas.
    // go: Helper.FilterMemDBs L1
    pub fn filter_mem_dbs(&self, old_schemas: Vec<Arc<DBInfo>>) -> Vec<Arc<DBInfo>> {
        old_schemas
            .into_iter()
            .filter(|db_info| !is_mem_db(&db_info.name.l))
            .collect()
    }

    /// GetRegionsTableInfo returns a map from region ID to its intersecting tables or indices.
    /// Assuming tables or indices key ranges never intersect; regions key ranges can intersect.
    // go: Helper.GetRegionsTableInfo L1
    pub async fn get_regions_table_info(
        &self,
        regions_info: &PdRegionsInfo,
        is: &InfoSchemaV2,
        filter: Option<DbFilter<'_>>,
    ) -> HashMap<i64, Vec<RegionTableInfo>> {
        let tables = self.get_tables_info_with_key_range(is, filter).await;
        let mut regions: Vec<&PdRegionInfo> = regions_info.regions.iter().collect();
        self.parse_regions_table_infos(&mut regions, &tables)
    }

    /// GetTablesInfoWithKeyRange returns a sorted slice containing table/index infos with key
    /// ranges of all tables in schemas.
    // go: Helper.GetTablesInfoWithKeyRange L1
    pub async fn get_tables_info_with_key_range(
        &self,
        is: &InfoSchemaV2,
        filter: Option<DbFilter<'_>>,
    ) -> Vec<TableInfoWithKeyRange> {
        let mut tables = Vec::new();
        let mut db_infos = is.all_schemas();
        if let Some(f) = filter {
            db_infos = f(db_infos);
        }
        for db in db_infos {
            let table_infos = match is.schema_table_infos(Ctx::background(), &db.name).await {
                Ok(t) => t.unwrap_or_default(),
                Err(err) => {
                    tidb_base::log_warn!(
                        "schema_table_infos failed in get_tables_info_with_key_range",
                        "db" => &db.name.o,
                        "error" => &err,
                    );
                    Vec::new()
                }
            };
            for table in table_infos {
                if let Some(pi) = table.partition.as_deref() {
                    for def in pi.definitions.iter().flatten() {
                        tables.push(new_table_info_with_key_range(
                            Arc::clone(&db),
                            Arc::clone(&table),
                            Some(def.clone()),
                            None,
                        ));
                    }
                } else {
                    tables.push(new_table_info_with_key_range(
                        Arc::clone(&db),
                        Arc::clone(&table),
                        None,
                        None,
                    ));
                }
                for index in table.indices.iter().flatten() {
                    if table.partition.is_none() || index.global {
                        tables.push(new_table_info_with_key_range(
                            Arc::clone(&db),
                            Arc::clone(&table),
                            None,
                            Some(Arc::clone(index)),
                        ));
                        continue;
                    }
                    if let Some(pi) = table.partition.as_deref() {
                        for def in pi.definitions.iter().flatten() {
                            tables.push(new_table_info_with_key_range(
                                Arc::clone(&db),
                                Arc::clone(&table),
                                Some(def.clone()),
                                Some(Arc::clone(index)),
                            ));
                        }
                    }
                }
            }
        }
        tables.sort_by(|i, j| i.start_key.cmp(&j.start_key));
        tables
    }

    /// ParseRegionsTableInfos parses the tables or indices in regions according to key range.
    // go: Helper.ParseRegionsTableInfos L1
    pub fn parse_regions_table_infos(
        &self,
        regions_info: &mut [&PdRegionInfo],
        tables: &[TableInfoWithKeyRange],
    ) -> HashMap<i64, Vec<RegionTableInfo>> {
        let mut table_infos = HashMap::with_capacity(regions_info.len());
        if tables.is_empty() || regions_info.is_empty() {
            return table_infos;
        }
        // tables is sorted in GetTablesInfoWithKeyRange.
        regions_info.sort_by(|i, j| i.start_key.cmp(&j.start_key));

        let mut idx = 0usize;
        'out_loop: for region in regions_info.iter() {
            let id = region.id;
            let entry = table_infos.entry(id).or_insert_with(Vec::new);
            while is_behind(*region, &tables[idx]) {
                idx += 1;
                if idx >= tables.len() {
                    break 'out_loop;
                }
            }
            let mut i = idx;
            while i < tables.len() && is_intersecting(*region, &tables[i]) {
                entry.push(tables[i].table_info.clone());
                i += 1;
            }
        }

        table_infos
    }
}

/// Optional schema filter predicate passed to `GetTablesInfoWithKeyRange` /
/// `GetRegionsTableInfo` (e.g. `Helper::filter_mem_dbs`).
pub type DbFilter<'a> = &'a (dyn Fn(Vec<Arc<DBInfo>>) -> Vec<Arc<DBInfo>> + Sync);

/// FrameItem includes a table/index frame matched from a region key (`helper.FrameItem`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FrameItem {
    pub db_name: String,
    pub table_name: String,
    pub table_id: i64,
    pub is_record: bool,
    pub record_id: i64,
    pub index_name: String,
    pub index_id: i64,
    pub index_values: Vec<String>,
}

/// Seam over Go's `*RegionFrameRange` (`D03.2`) so `CSD1` ports `FindTableIndexOfRegion` /
/// `findRangeInTable` / `findRangeInPhysicalTable` without prematurely tagging `D03.2` symbols.
pub trait RegionFrameMatcher {
    // glue: D03.2 RegionFrameRange.GetRecordFrame seam
    fn get_record_frame(
        &mut self,
        table_id: i64,
        db_name: &str,
        table_name: &str,
        is_common_handle: bool,
    ) -> Option<FrameItem>;

    // glue: D03.2 RegionFrameRange.GetIndexFrame seam
    fn get_index_frame(
        &mut self,
        table_id: i64,
        index_id: i64,
        db_name: &str,
        table_name: &str,
        index_name: &str,
    ) -> Option<FrameItem>;
}

// go: findRangeInTable L2 (takes RegionFrameMatcher seam for D03.2 RegionFrameRange)
fn find_range_in_table<R: RegionFrameMatcher + ?Sized>(
    hot_range: &mut R,
    db: &DBInfo,
    tbl: &TableInfo,
) -> Option<FrameItem> {
    let indices = tbl.indices.as_deref().unwrap_or(&[]);
    let Some(pi) = tbl.get_partition_info() else {
        return find_range_in_physical_table(
            hot_range,
            tbl.id,
            &db.name.o,
            &tbl.name.o,
            indices,
            tbl.is_common_handle,
        );
    };

    for def in pi.definitions.iter().flatten() {
        let table_partition = format!("{}({})", tbl.name.o, def.name.o);
        if let Some(f) = find_range_in_physical_table(
            hot_range,
            def.id,
            &db.name.o,
            &table_partition,
            indices,
            tbl.is_common_handle,
        ) {
            return Some(f);
        }
    }
    None
}

// go: findRangeInPhysicalTable L2 (takes RegionFrameMatcher seam for D03.2 RegionFrameRange)
fn find_range_in_physical_table<R: RegionFrameMatcher + ?Sized>(
    hot_range: &mut R,
    physical_id: i64,
    db_name: &str,
    tbl_name: &str,
    indices: &[Arc<IndexInfo>],
    is_common_handle: bool,
) -> Option<FrameItem> {
    if let Some(f) = hot_range.get_record_frame(physical_id, db_name, tbl_name, is_common_handle) {
        return Some(f);
    }
    for idx in indices {
        if let Some(f) =
            hot_range.get_index_frame(physical_id, idx.id, db_name, tbl_name, &idx.name.o)
        {
            return Some(f);
        }
    }
    None
}

// glue: serde helper treating JSON null as T::default() (matching Go encoding/json nil slices)
fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Option::deserialize(deserializer)?.unwrap_or_default())
}

/// PD HTTP diagnostic client facade wrapping [`DiagStorage::pd_http_get`] (`pd/client/http`).
pub struct PdHttpHelperClient<'a> {
    diag: &'a dyn DiagStorage,
    caller_id: &'static str,
    timeout: Duration,
}

impl<'a> PdHttpHelperClient<'a> {
    /// Constructs a [`PdHttpHelperClient`] directly from a [`DiagStorage`] reference.
    // glue: direct PdHttpHelperClient constructor for Domain::get_pd_http_client and D12.15 SHOW executors
    pub fn from_diag(diag: &'a dyn DiagStorage) -> Self {
        Self {
            diag,
            caller_id: "tidb-store-helper",
            timeout: DEFAULT_PD_HTTP_TIMEOUT,
        }
    }

    // glue: shared GET + JSON decode helper for PD HTTP diagnostic endpoints
    async fn get_json<T: serde::de::DeserializeOwned>(
        &self,
        api_name: &str,
        path: &str,
    ) -> Result<T, Error> {
        let headers = [("X-Caller-ID", self.caller_id)];
        let start = std::time::Instant::now();
        let resp = match self
            .diag
            .pd_http_get(path, &headers, None, self.timeout)
            .await
        {
            Ok(resp) => {
                tidb_metrics::pd_api_execution_observe(api_name, start.elapsed());
                tidb_metrics::pd_api_request_inc(api_name, &pd_http_status_label(resp.status));
                resp
            }
            Err(err) => {
                tidb_metrics::pd_api_request_inc(api_name, "network error");
                return Err(err);
            }
        };
        if resp.status != 200 {
            let body = String::from_utf8_lossy(&resp.body);
            return Err(errors::new(format!(
                "pd http request '{path}' failed with status {}: {}",
                resp.status,
                body.trim()
            )));
        }
        serde_json::from_slice(&resp.body)
            .map_err(|e| errors::new(format!("failed to decode pd http response '{path}': {e}")))
    }

    // glue: shared GET + JSON decode helper mirroring Go infosync.pdResponseHandler
    // (`pkg/domain/infosync/info.go:555-577`), where HTTP 404 Not Found and 412 Precondition
    // Failed return the zero value (`T::default()`) with no error.
    async fn get_json_infosync<T: serde::de::DeserializeOwned + Default>(
        &self,
        api_name: &str,
        path: &str,
    ) -> Result<T, Error> {
        let headers = [("X-Caller-ID", self.caller_id)];
        let start = std::time::Instant::now();
        let resp = match self
            .diag
            .pd_http_get(path, &headers, None, self.timeout)
            .await
        {
            Ok(resp) => {
                tidb_metrics::pd_api_execution_observe(api_name, start.elapsed());
                tidb_metrics::pd_api_request_inc(api_name, &pd_http_status_label(resp.status));
                resp
            }
            Err(err) => {
                tidb_metrics::pd_api_request_inc(api_name, "network error");
                return Err(err);
            }
        };
        if resp.status == 200 {
            return serde_json::from_slice(&resp.body).map_err(|e| {
                errors::new(format!("failed to decode pd http response '{path}': {e}"))
            });
        }
        tidb_base::log_warn!(
            "response not 200",
            "method" => "GET",
            "url" => path,
            "http status" => resp.status as i64
        );
        if resp.status == 404 || resp.status == 412 {
            return Ok(T::default());
        }
        // Mirror Go `infosync.pdResponseHandler` (`pkg/domain/infosync/info.go:573-575`):
        // `return ErrHTTPServiceError.FastGen("%s", bodyBytes)` (error 8243, raw untrimmed body).
        // Note: Go `%s` on `[]byte` preserves invalid UTF-8 bytes verbatim; PD HTTP responses are
        // JSON/text in practice, so `from_utf8_lossy` is exact for real PD error bodies.
        let body = String::from_utf8_lossy(&resp.body).into_owned();
        Err(tidb_base::dbterror::ClassDomain
            .new_std(tidb_base::errno::ErrHTTPServiceError)
            .fast_gen("%s", vec![tidb_base::gofmt::Arg::from(body)]))
    }

    /// `pd.Client.GetStores` (`GET /pd/api/v1/stores`).
    // glue: pd/client/http.GetStores
    pub async fn get_stores(&self) -> Result<PdStoresInfo, Error> {
        self.get_json("GetStores", "/pd/api/v1/stores").await
    }

    /// `pd.Client.GetRegions` (`GET /pd/api/v1/regions`).
    // glue: pd/client/http.GetRegions
    pub async fn get_regions(&self) -> Result<PdRegionsInfo, Error> {
        self.get_json("GetRegions", "/pd/api/v1/regions").await
    }

    /// `pd.Client.GetRegionByKey` (`GET /pd/api/v1/region/key/<url.QueryEscape(key)>`).
    // glue: pd/client/http.GetRegionByKey
    pub async fn get_region_by_key(&self, key: &[u8]) -> Result<PdRegionInfo, Error> {
        let escaped = String::from_utf8_lossy(&query_escape(key)).into_owned();
        self.get_json(
            "GetRegionByKey",
            &format!("/pd/api/v1/region/key/{escaped}"),
        )
        .await
    }

    /// `pd.Client.GetRegionsByKeyRange` (`GET /pd/api/v1/regions/key?key=...&end_key=...&limit=...`).
    // glue: pd/client/http.GetRegionsByKeyRange
    pub async fn get_regions_by_key_range(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: i64,
    ) -> Result<PdRegionsInfo, Error> {
        let start_escaped = String::from_utf8_lossy(&query_escape(start_key)).into_owned();
        let end_escaped = String::from_utf8_lossy(&query_escape(end_key)).into_owned();
        self.get_json(
            "GetRegionsByKeyRange",
            &format!(
                "/pd/api/v1/regions/key?key={start_escaped}&end_key={end_escaped}&limit={limit}"
            ),
        )
        .await
    }

    /// `pd.Client.GetHotReadRegions` (`GET /pd/api/v1/hotspot/regions/read`).
    // glue: pd/client/http.GetHotReadRegions
    pub async fn get_hot_read_regions(&self) -> Result<PdStoreHotPeersInfos, Error> {
        self.get_json("GetHotReadRegions", "/pd/api/v1/hotspot/regions/read")
            .await
    }

    /// `pd.Client.GetHotWriteRegions` (`GET /pd/api/v1/hotspot/regions/write`).
    // glue: pd/client/http.GetHotWriteRegions
    pub async fn get_hot_write_regions(&self) -> Result<PdStoreHotPeersInfos, Error> {
        self.get_json("GetHotWriteRegions", "/pd/api/v1/hotspot/regions/write")
            .await
    }

    /// `pd.Client.GetRegionByID` (`GET /pd/api/v1/region/id/<id>`).
    // glue: pd/client/http.GetRegionByID
    pub async fn get_region_by_id(&self, region_id: u64) -> Result<PdRegionInfo, Error> {
        self.get_json(
            "GetRegionByID",
            &format!("/pd/api/v1/region/id/{region_id}"),
        )
        .await
    }

    /// `pd.Client.GetRegionsByStoreID` (`GET /pd/api/v1/regions/store/<store_id>`).
    // glue: pd/client/http.GetRegionsByStoreID
    pub async fn get_regions_by_store_id(&self, store_id: u64) -> Result<PdRegionsInfo, Error> {
        self.get_json(
            "GetRegionsByStoreID",
            &format!("/pd/api/v1/regions/store/{store_id}"),
        )
        .await
    }

    /// `pd.Client.GetRegionStatusByKeyRange` (`GET /pd/api/v1/stats/region?start_key=...&end_key=...[&count]`).
    // glue: pd/client/http.GetRegionStatusByKeyRange
    pub async fn get_region_status_by_key_range(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        only_count: bool,
    ) -> Result<PdRegionStats, Error> {
        let start_escaped = String::from_utf8_lossy(&query_escape(start_key)).into_owned();
        let end_escaped = String::from_utf8_lossy(&query_escape(end_key)).into_owned();
        let path = if only_count {
            format!("/pd/api/v1/stats/region?start_key={start_escaped}&end_key={end_escaped}&count")
        } else {
            format!("/pd/api/v1/stats/region?start_key={start_escaped}&end_key={end_escaped}")
        };
        self.get_json("GetRegionStatusByKeyRange", &path).await
    }

    /// `pd.Client.GetAllRegionLabelRules` (`GET /pd/api/v1/config/region-label/rules`).
    // glue: pd/client/http.GetAllRegionLabelRules
    pub async fn get_all_region_label_rules(&self) -> Result<Vec<PdLabelRule>, Error> {
        let rules: Option<Vec<PdLabelRuleRaw>> = self
            .get_json(
                "GetAllRegionLabelRules",
                "/pd/api/v1/config/region-label/rules",
            )
            .await?;
        Ok(rules
            .unwrap_or_default()
            .into_iter()
            .map(PdLabelRule::from_raw)
            .collect())
    }

    /// `infosync.GetReplicationState` / `pd.Client.GetRegionsReplicatedStateByKeyRange`
    /// (`GET /pd/api/v1/regions/replicated?startKey=<hex>&endKey=<hex>`).
    // go: pkg/domain/infosync/region.go GetReplicationState L2 (takes explicit PdHttpHelperClient instead of global InfoSyncer and returns raw PD state decoded via PlacementScheduleState::from_pd_state, N2)
    pub async fn get_regions_replicated_state_by_key_range(
        &self,
        start_key: &[u8],
        end_key: &[u8],
    ) -> Result<String, Error> {
        let start_hex = hex_encode_lower(start_key);
        let end_hex = hex_encode_lower(end_key);
        let path = format!("/pd/api/v1/regions/replicated?startKey={start_hex}&endKey={end_hex}");
        self.get_json_infosync("GetRegionsReplicatedStateByKeyRange", &path)
            .await
    }

    /// `infosync.GetRegionDistributionByKeyRange` / `pd.Client.GetRegionDistributionByKeyRange`
    /// (`GET /pd/api/v1/stats/region?use_hot&start_key=...&end_key=...&engine=...`).
    ///
    /// Decodes PD's `RegionStats` response and aggregates per-store distributions in deterministic
    /// ascending `store_id` order (`[M-MAPORDER]`, `pd/client/http/interface.go:351-386`).
    // go: pkg/domain/infosync/region.go GetRegionDistributionByKeyRange L2 (takes explicit PdHttpHelperClient instead of global InfoSyncer, N2)
    pub async fn get_region_distribution_by_key_range(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        engine: &str,
    ) -> Result<Vec<PdRegionDistribution>, Error> {
        let start_escaped = String::from_utf8_lossy(&query_escape(start_key)).into_owned();
        let end_escaped = String::from_utf8_lossy(&query_escape(end_key)).into_owned();
        let path = format!(
            "/pd/api/v1/stats/region?use_hot&start_key={start_escaped}&end_key={end_escaped}&engine={engine}"
        );
        let stats: PdRegionStats = self
            .get_json_infosync("GetRegionDistributionsByKeyRange", &path)
            .await?;
        let mut distributions = Vec::with_capacity(stats.store_peer_count.len());
        for (&store_id, &region_peer_count) in &stats.store_peer_count {
            distributions.push(PdRegionDistribution {
                store_id,
                engine_type: stats
                    .store_engine
                    .get(&store_id)
                    .cloned()
                    .unwrap_or_default(),
                region_leader_count: stats
                    .store_leader_count
                    .get(&store_id)
                    .copied()
                    .unwrap_or(0),
                region_peer_count,
                approximate_size: stats.store_peer_size.get(&store_id).copied().unwrap_or(0),
                approximate_keys: stats.store_peer_keys.get(&store_id).copied().unwrap_or(0),
                region_write_bytes: stats.store_write_bytes.get(&store_id).copied().unwrap_or(0),
                region_write_keys: stats.store_write_keys.get(&store_id).copied().unwrap_or(0),
                region_write_query: stats.store_write_query.get(&store_id).copied().unwrap_or(0),
                region_leader_read_bytes: stats
                    .store_leader_read_bytes
                    .get(&store_id)
                    .copied()
                    .unwrap_or(0),
                region_leader_read_keys: stats
                    .store_leader_read_keys
                    .get(&store_id)
                    .copied()
                    .unwrap_or(0),
                region_leader_read_query: stats
                    .store_leader_read_query
                    .get(&store_id)
                    .copied()
                    .unwrap_or(0),
                region_peer_read_bytes: stats
                    .store_peer_read_bytes
                    .get(&store_id)
                    .copied()
                    .unwrap_or(0),
                region_peer_read_keys: stats
                    .store_peer_read_keys
                    .get(&store_id)
                    .copied()
                    .unwrap_or(0),
                region_peer_read_query: stats
                    .store_peer_read_query
                    .get(&store_id)
                    .copied()
                    .unwrap_or(0),
            });
        }
        Ok(distributions)
    }

    /// `infosync.GetSchedulerConfig` / `pd.Client.GetSchedulerConfig`
    /// (`GET /pd/api/v1/scheduler-config/<name>/list`).
    // go: pkg/domain/infosync/region.go GetSchedulerConfig L2 (takes explicit PdHttpHelperClient instead of global InfoSyncer, N2)
    pub async fn get_scheduler_config(&self, name: &str) -> Result<serde_json::Value, Error> {
        let path = format!("/pd/api/v1/scheduler-config/{name}/list");
        self.get_json_infosync("GetSchedulerConfig", &path).await
    }

    /// Pure-Rust projection of `GetSchedulerConfig(ctx, "balance-range-scheduler")` for
    /// `SHOW DISTRIBUTION JOB[S]` (keeps `serde_json` out of `tidb-executor`).
    ///
    /// Returns `Ok(Vec::new())` when PD responds with a non-array JSON value (matching Go
    /// `pkg/executor/show.go:2480-2484`), and errors when an array element is not a JSON object.
    // glue: pd/client/http.GetSchedulerConfig -> Vec<PdDistributionJob> (D12.15 P1)
    pub async fn get_distribution_jobs(
        &self,
        scheduler_name: &str,
    ) -> Result<Vec<PdDistributionJob>, Error> {
        let config = self.get_scheduler_config(scheduler_name).await?;
        parse_distribution_jobs_value(&config)
    }

    /// `infosync.PDPlacementManager.GetRuleBundle` / `pd.Client.GetPlacementRuleBundleByGroup`
    /// (`GET /pd/api/v1/config/placement-rule/<group>`).
    // go: pkg/domain/infosync/placement_manager.go PDPlacementManager.GetRuleBundle L2 (takes explicit PdHttpHelperClient instead of PDPlacementManager struct, N2)
    pub async fn get_placement_rule_bundle_by_group(
        &self,
        group: &str,
    ) -> Result<PdGroupBundle, Error> {
        let path = format!("/pd/api/v1/config/placement-rule/{group}");
        let mut bundle: PdGroupBundle = self
            .get_json_infosync("GetPlacementRuleBundleByGroup", &path)
            .await?;
        bundle.group_id = group.to_owned();
        Ok(bundle)
    }

    /// `affinity.GetAllGroupStates` / `pd.Client.GetAllAffinityGroups`
    /// (`GET /pd/api/v2/affinity-groups`).
    ///
    /// Returns a deterministic [`BTreeMap`] keyed by group ID (`[M-MAPORDER]`).
    // go: pkg/domain/affinity/interface.go GetAllGroupStates L2 (takes explicit PdHttpHelperClient instead of global affinity.pdClient, N2)
    pub async fn get_all_affinity_groups(
        &self,
    ) -> Result<BTreeMap<String, PdAffinityGroupState>, Error> {
        let resp: PdAffinityGroupsResponse = self
            .get_json_infosync("GetAllAffinityGroups", "/pd/api/v2/affinity-groups")
            .await?;
        Ok(resp
            .affinity_groups
            .into_iter()
            .filter_map(|(k, v)| v.map(|s| (k, s)))
            .collect())
    }
}

/// Formats an HTTP status code like Go `http.Response.Status` (`"200 OK"`, `"404 Not Found"`, etc.).
// glue: Go http.Response.Status formatting for tidb_server_pd_api_request_total{result}
fn pd_http_status_label(status: u16) -> String {
    let reason = match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        409 => "Conflict",
        412 => "Precondition Failed",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "",
    };
    if reason.is_empty() {
        status.to_string()
    } else {
        format!("{status} {reason}")
    }
}

/// Parses the raw JSON value returned by `GetSchedulerConfig` into [`PdDistributionJob`]s.
// glue: JSON -> Vec<PdDistributionJob> decoder matching Go show.go:2480-2565
pub fn parse_distribution_jobs_value(
    config: &serde_json::Value,
) -> Result<Vec<PdDistributionJob>, Error> {
    let Some(configs) = config.as_array() else {
        return Ok(Vec::new());
    };
    let mut jobs = Vec::with_capacity(configs.len());
    for cfg in configs {
        let Some(obj) = cfg.as_object() else {
            return Err(errors::new(format!("failed to unmarshal proto: {cfg}")));
        };
        let job_id = obj
            .get("job-id")
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_f64().filter(|f| *f >= 0.0).map(|f| f as u64))
            })
            .ok_or_else(|| errors::new("failed to unmarshal proto: missing job-id"))?;
        let alias = obj
            .get("alias")
            .and_then(|v| v.as_str())
            .ok_or_else(|| errors::new("failed to unmarshal proto: missing alias"))?
            .to_owned();
        let engine = obj
            .get("engine")
            .and_then(|v| v.as_str())
            .ok_or_else(|| errors::new("failed to unmarshal proto: missing engine"))?
            .to_owned();
        let rule = obj
            .get("rule")
            .and_then(|v| v.as_str())
            .ok_or_else(|| errors::new("failed to unmarshal proto: missing rule"))?
            .to_owned();
        let status = obj
            .get("status")
            .and_then(|v| v.as_str())
            .ok_or_else(|| errors::new("failed to unmarshal proto: missing status"))?
            .to_owned();
        let timeout = obj
            .get("timeout")
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_f64().filter(|f| *f >= 0.0).map(|f| f as u64))
            })
            .ok_or_else(|| errors::new("failed to unmarshal proto: missing timeout"))?;
        let opt_str = |key: &str| -> Result<Option<String>, Error> {
            match obj.get(key) {
                None | Some(serde_json::Value::Null) => Ok(None),
                Some(serde_json::Value::String(s)) => Ok(Some(s.clone())),
                Some(_) => Err(errors::new(format!(
                    "failed to unmarshal proto: {key} is not a string"
                ))),
            }
        };
        jobs.push(PdDistributionJob {
            job_id,
            alias,
            engine,
            rule,
            status,
            timeout,
            create: opt_str("create")?,
            start: opt_str("start")?,
            finish: opt_str("finish")?,
        });
    }
    Ok(jobs)
}

// glue: lowercase hex encoder matching pd/client/http KeyRange.EscapeAsHexStr
fn hex_encode_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// RegionFrameRange contains the start and end frames covered by a region (`helper.go:365-369`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RegionFrameRange {
    pub first: FrameItem,
    pub last: FrameItem,
}

/// `NewRegionFrameRange` (`pkg/store/helper/helper.go:452-488`).
// go: NewRegionFrameRange L1
pub fn new_region_frame_range(start_key: &[u8], end_key: &[u8]) -> Result<RegionFrameRange, Error> {
    let first = if !start_key.is_empty() {
        new_frame_item_from_region_key(start_key)?
    } else {
        FrameItem {
            index_id: i64::MIN,
            is_record: false,
            table_id: i64::MIN,
            ..FrameItem::default()
        }
    };
    let last = if !end_key.is_empty() {
        new_frame_item_from_region_key(end_key)?
    } else {
        FrameItem {
            table_id: i64::MAX,
            index_id: i64::MAX,
            is_record: true,
            ..FrameItem::default()
        }
    };
    Ok(RegionFrameRange { first, last })
}

/// `NewFrameItemFromRegionKey` (`pkg/store/helper/helper.go:492-552`).
// go: NewFrameItemFromRegionKey L1
pub fn new_frame_item_from_region_key(key: &[u8]) -> Result<FrameItem, Error> {
    const TABLE_PREFIX: &[u8] = b"t";
    const TABLE_SPLIT_KEY_LEN: usize = 9; // len("t") + 8-byte encoded int64

    let mut frame = FrameItem::default();
    let (table_id, index_id, is_record, head_res) = decode_key_head(key);
    frame.table_id = table_id;
    frame.index_id = index_id;
    frame.is_record = is_record;
    if head_res.is_ok() {
        let sub_err = if frame.is_record {
            match decode_record_key(key) {
                Ok((_, handle)) => {
                    if handle.is_int() {
                        frame.record_id = handle.int_value();
                    } else {
                        let data = handle.data()?;
                        frame.index_name = "PRIMARY".to_owned();
                        frame.index_values = Vec::with_capacity(data.len());
                        for datum in data {
                            let s = datum.to_string()?;
                            frame
                                .index_values
                                .push(String::from_utf8_lossy(&s).into_owned());
                        }
                    }
                    None
                }
                Err(err) => Some(err),
            }
        } else {
            match decode_index_key(key) {
                Ok((_, _, vals)) => {
                    frame.index_values = vals
                        .into_iter()
                        .map(|v| String::from_utf8_lossy(&v).into_owned())
                        .collect();
                    None
                }
                Err(err) => Some(err),
            }
        };
        if let Some(err) = sub_err {
            let key_hex = bytes_key_to_hex(key);
            tidb_base::log_warn!(
                "decode region key failed",
                "key" => &key_hex,
                "error" => &err,
            );
        }
        return Ok(frame);
    }
    if key.starts_with(TABLE_PREFIX) {
        if key.len() == TABLE_SPLIT_KEY_LEN {
            frame.table_id = decode_table_id(key);
            return Ok(frame);
        }
        return Err(head_res.unwrap_err());
    }
    if key < TABLE_PREFIX {
        frame.table_id = i64::MIN;
        frame.index_id = i64::MIN;
        frame.is_record = false;
        return Ok(frame);
    }
    frame.table_id = i64::MAX;
    frame.is_record = true;
    Ok(frame)
}

impl RegionFrameMatcher for RegionFrameRange {
    /// `RegionFrameRange.GetRecordFrame` (`pkg/store/helper/helper.go:556-575`).
    // go: RegionFrameRange.GetRecordFrame L1
    fn get_record_frame(
        &mut self,
        table_id: i64,
        db_name: &str,
        table_name: &str,
        is_common_handle: bool,
    ) -> Option<FrameItem> {
        let mut f = if table_id == self.first.table_id && self.first.is_record {
            self.first.db_name = db_name.to_owned();
            self.first.table_name = table_name.to_owned();
            Some(self.first.clone())
        } else if table_id == self.last.table_id && self.last.is_record {
            self.last.db_name = db_name.to_owned();
            self.last.table_name = table_name.to_owned();
            Some(self.last.clone())
        } else if table_id >= self.first.table_id && table_id < self.last.table_id {
            Some(FrameItem {
                db_name: db_name.to_owned(),
                table_name: table_name.to_owned(),
                table_id,
                is_record: true,
                ..FrameItem::default()
            })
        } else {
            None
        };
        if let Some(ref mut item) = f
            && item.is_record
            && is_common_handle
        {
            item.index_name = "PRIMARY".to_owned();
        }
        f
    }

    /// `RegionFrameRange.GetIndexFrame` (`pkg/store/helper/helper.go:579-602`).
    // go: RegionFrameRange.GetIndexFrame L1
    fn get_index_frame(
        &mut self,
        table_id: i64,
        index_id: i64,
        db_name: &str,
        table_name: &str,
        index_name: &str,
    ) -> Option<FrameItem> {
        if table_id == self.first.table_id
            && !self.first.is_record
            && index_id == self.first.index_id
        {
            self.first.db_name = db_name.to_owned();
            self.first.table_name = table_name.to_owned();
            self.first.index_name = index_name.to_owned();
            return Some(self.first.clone());
        }
        if table_id == self.last.table_id && index_id == self.last.index_id {
            self.last.db_name = db_name.to_owned();
            self.last.table_name = table_name.to_owned();
            self.last.index_name = index_name.to_owned();
            return Some(self.last.clone());
        }
        let greater_than_first = table_id > self.first.table_id
            || (table_id == self.first.table_id
                && !self.first.is_record
                && index_id > self.first.index_id);
        let less_than_last = table_id < self.last.table_id
            || (table_id == self.last.table_id
                && (self.last.is_record || index_id < self.last.index_id));
        if greater_than_first && less_than_last {
            return Some(FrameItem {
                db_name: db_name.to_owned(),
                table_name: table_name.to_owned(),
                table_id,
                is_record: false,
                index_name: index_name.to_owned(),
                index_id,
                ..FrameItem::default()
            });
        }
        None
    }
}

/// PD HTTP `HotPeerStatShow` (`pd/client/http/types.go:179-192`).
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
pub struct PdHotPeerStatShow {
    #[serde(default)]
    pub store_id: u64,
    #[serde(default)]
    pub region_id: u64,
    #[serde(default)]
    pub hot_degree: i64,
    #[serde(default, rename = "flow_bytes")]
    pub byte_rate: f64,
}

/// PD HTTP `HotPeersStat` (`pd/client/http/types.go:165-176`).
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
pub struct PdHotPeersStat {
    #[serde(
        default,
        rename = "statistics",
        deserialize_with = "deserialize_null_default"
    )]
    pub stats: Vec<PdHotPeerStatShow>,
}

/// PD HTTP `StoreHotPeersInfos` (`pd/client/http/types.go:156-159`).
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
pub struct PdStoreHotPeersInfos {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub as_leader: BTreeMap<String, Option<PdHotPeersStat>>,
}

/// Request payload for PD `GET /pd/api/v1/hotspot/regions/history` (`memtable_reader.go:657-666`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryHotRegionsRequest {
    #[serde(skip_serializing_if = "is_zero_i64")]
    pub start_time: i64,
    #[serde(skip_serializing_if = "is_zero_i64")]
    pub end_time: i64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub region_ids: Vec<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub store_ids: Vec<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub peer_ids: Vec<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub is_learners: Vec<bool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub is_leaders: Vec<bool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hot_region_type: Vec<String>,
}

fn is_zero_i64(v: &i64) -> bool {
    *v == 0
}

/// One historical hot region entry from PD (`memtable_reader.go:676-690`).
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
pub struct HistoryHotRegion {
    #[serde(default)]
    pub update_time: i64,
    #[serde(default)]
    pub region_id: u64,
    #[serde(default)]
    pub store_id: u64,
    #[serde(default)]
    pub peer_id: u64,
    #[serde(default)]
    pub is_learner: bool,
    #[serde(default)]
    pub is_leader: bool,
    #[serde(default)]
    pub hot_region_type: String,
    #[serde(default)]
    pub hot_degree: i64,
    #[serde(default)]
    pub flow_bytes: f64,
    #[serde(default)]
    pub key_rate: f64,
    #[serde(default)]
    pub query_rate: f64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub start_key: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub end_key: String,
}

/// Response payload from PD `GET /pd/api/v1/hotspot/regions/history` (`memtable_reader.go:670-672`).
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
pub struct HistoryHotRegions {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub history_hot_region: Vec<HistoryHotRegion>,
}

/// Queries one PD member's `/pd/api/v1/hotspot/regions/history` endpoint with
/// `PD-Allow-follower-handle: true` (`memtable_reader.go:730-764`).
// glue: per-PD HTTP client call for hotRegionsHistoryRetriver.startRetrieving
pub async fn fetch_history_hot_regions_from_node(
    diag: &dyn DiagStorage,
    addr: &str,
    req: &HistoryHotRegionsRequest,
) -> Result<HistoryHotRegions, Error> {
    const HOT_HISTORY_PATH: &str = "/pd/api/v1/hotspot/regions/history";
    let body = serde_json::to_vec(req)
        .map_err(|e| errors::new(format!("marshal HistoryHotRegionsRequest failed: {e}")))?;
    let resp = diag
        .http_get_node(
            addr,
            HOT_HISTORY_PATH,
            &[("PD-Allow-follower-handle", "true")],
            Some(&body),
            Duration::from_secs(30),
        )
        .await?;
    if resp.status != 200 {
        return Err(errors::new(format!(
            "request http://{addr}{HOT_HISTORY_PATH} failed: {}",
            resp.status_text()
        )));
    }
    serde_json::from_slice(&resp.body).map_err(|e| {
        errors::new(format!(
            "decode history hot regions response from {addr} failed: {e}"
        ))
    })
}

/// PD HTTP `RegionEpoch` (`pd/client/http/types.go`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct PdRegionEpoch {
    #[serde(default)]
    pub conf_ver: i64,
    #[serde(default)]
    pub version: i64,
}

/// PD HTTP `RegionPeer` (`pd/client/http/types.go`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct PdRegionPeer {
    #[serde(default)]
    pub id: i64,
    #[serde(default)]
    pub store_id: i64,
    #[serde(default)]
    pub is_learner: bool,
}

/// PD HTTP `RegionPeerStat` (`pd/client/http/types.go`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct PdRegionPeerStat {
    #[serde(default)]
    pub peer: PdRegionPeer,
    #[serde(default)]
    pub down_seconds: i64,
}

/// PD HTTP `ReplicationStatus` (`pd/client/http/types.go`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct PdReplicationStatus {
    #[serde(default)]
    pub state: String,
    #[serde(default)]
    pub state_id: i64,
}

/// PD HTTP region descriptor (`pd.RegionInfo`, `pd/client/http/types.go:71-86`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct PdRegionInfo {
    #[serde(default)]
    pub id: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub start_key: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub end_key: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub epoch: PdRegionEpoch,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub peers: Vec<PdRegionPeer>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub leader: PdRegionPeer,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub down_peers: Vec<PdRegionPeerStat>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub pending_peers: Vec<PdRegionPeer>,
    #[serde(default)]
    pub written_bytes: u64,
    #[serde(default)]
    pub read_bytes: u64,
    #[serde(default)]
    pub approximate_size: i64,
    #[serde(default)]
    pub approximate_keys: i64,
    #[serde(default)]
    pub replication_status: Option<PdReplicationStatus>,
}

/// PD HTTP regions collection (`pd.RegionsInfo`, `pd/client/http/types.go:120-153`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct PdRegionsInfo {
    #[serde(default)]
    pub count: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub regions: Vec<PdRegionInfo>,
}

impl PdRegionsInfo {
    /// Merges two [`PdRegionsInfo`] collections by region ID, returning entries in deterministic
    /// ascending `id` order (`[M-MAPORDER]`, Go `pd.RegionsInfo.Merge`).
    // glue: pd/client/http.RegionsInfo.Merge
    pub fn merge(a: Option<Self>, b: Option<Self>) -> Self {
        let mut by_id: BTreeMap<i64, PdRegionInfo> = BTreeMap::new();
        if let Some(ri) = a {
            for r in ri.regions {
                by_id.insert(r.id, r);
            }
        }
        if let Some(other) = b {
            for r in other.regions {
                by_id.insert(r.id, r);
            }
        }
        let regions: Vec<PdRegionInfo> = by_id.into_values().collect();
        let count = regions.len() as i64;
        Self { count, regions }
    }
}

/// PD HTTP `StoreLabel` (`pd/client/http/types.go:289-292`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct PdStoreLabel {
    #[serde(default)]
    pub key: String,
    #[serde(default)]
    pub value: String,
}

/// PD HTTP `MetaStore` (`pd/client/http/types.go:276-286`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct PdMetaStore {
    #[serde(default)]
    pub id: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub address: String,
    #[serde(default)]
    pub state: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub state_name: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub version: String,
    #[serde(default)]
    pub labels: Option<Vec<PdStoreLabel>>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub status_address: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub git_hash: String,
    #[serde(default)]
    pub start_timestamp: i64,
}

impl PdMetaStore {
    /// Serializes [`Self::labels`] to JSON bytes matching Go `json.Marshal(store.Labels)`
    /// (`None` -> `null`, `Some([])` -> `[]`, `Some([...])` -> `[{"key":...,"value":...}]`).
    // glue: json.Marshal(store.Labels) helper avoiding direct serde_json dep in tidb-executor
    pub fn labels_json_bytes(&self) -> Result<Vec<u8>, Error> {
        serde_json::to_vec(&self.labels).map_err(|e| errors::new(e.to_string()))
    }
}

/// PD HTTP `StoreStatus` (`pd/client/http/types.go:295-309`).
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
pub struct PdStoreStatus {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub capacity: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub available: String,
    #[serde(default)]
    pub leader_count: i64,
    #[serde(default)]
    pub leader_weight: f64,
    #[serde(default)]
    pub leader_score: f64,
    #[serde(default)]
    pub leader_size: i64,
    #[serde(default)]
    pub region_count: i64,
    #[serde(default)]
    pub region_weight: f64,
    #[serde(default)]
    pub region_score: f64,
    #[serde(default)]
    pub region_size: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub start_ts: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub last_heartbeat_ts: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub uptime: String,
}

/// PD HTTP `StoreInfo` (`pd/client/http/types.go:270-273`).
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
pub struct PdStoreInfo {
    #[serde(default)]
    pub store: PdMetaStore,
    #[serde(default)]
    pub status: PdStoreStatus,
}

/// PD HTTP `StoresInfo` (`pd/client/http/types.go:264-267`).
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
pub struct PdStoresInfo {
    #[serde(default)]
    pub count: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub stores: Vec<PdStoreInfo>,
}

/// PD HTTP `RegionStats` (`pd/client/http/types.go:312-331`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct PdRegionStats {
    #[serde(default)]
    pub count: i64,
    #[serde(default)]
    pub empty_count: i64,
    #[serde(default)]
    pub storage_size: i64,
    #[serde(default)]
    pub storage_keys: i64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub store_leader_count: BTreeMap<u64, i64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub store_peer_count: BTreeMap<u64, i64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub store_peer_size: BTreeMap<u64, i64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub store_peer_keys: BTreeMap<u64, i64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub store_write_bytes: BTreeMap<u64, u64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub store_write_keys: BTreeMap<u64, u64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub store_write_query: BTreeMap<u64, u64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub store_leader_read_bytes: BTreeMap<u64, u64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub store_leader_read_keys: BTreeMap<u64, u64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub store_leader_read_query: BTreeMap<u64, u64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub store_peer_read_bytes: BTreeMap<u64, u64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub store_peer_read_keys: BTreeMap<u64, u64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub store_peer_read_query: BTreeMap<u64, u64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub store_engine: BTreeMap<u64, String>,
}

/// PD HTTP `RegionDistribution` (`pd/client/http/types.go:230-250`, returned by
/// `GetRegionDistributionByKeyRange`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PdRegionDistribution {
    pub store_id: u64,
    pub engine_type: String,
    pub region_leader_count: i64,
    pub region_peer_count: i64,
    pub approximate_size: i64,
    pub approximate_keys: i64,
    pub region_write_bytes: u64,
    pub region_write_keys: u64,
    pub region_write_query: u64,
    pub region_leader_read_bytes: u64,
    pub region_leader_read_keys: u64,
    pub region_leader_read_query: u64,
    pub region_peer_read_bytes: u64,
    pub region_peer_read_keys: u64,
    pub region_peer_read_query: u64,
}

/// Pure-Rust representation of one `balance-range-scheduler` job entry returned by PD
/// `GET /pd/api/v1/scheduler-config/balance-range-scheduler/list` (`pkg/executor/show.go:2514`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PdDistributionJob {
    pub job_id: u64,
    pub alias: String,
    pub engine: String,
    pub rule: String,
    pub status: String,
    pub timeout: u64,
    pub create: Option<String>,
    pub start: Option<String>,
    pub finish: Option<String>,
}

/// Third-valued placement scheduling state (`pkg/domain/infosync/region.go:25-47`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum PlacementScheduleState {
    #[default]
    Pending,
    InProgress,
    Scheduled,
}

/// PD HTTP placement `Rule` projection (`pd/client/http/types.go`, `GetPlacementRuleBundleByGroup`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
pub struct PdPlacementRule {
    #[serde(default)]
    pub group_id: String,
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub start_key: String,
    #[serde(default)]
    pub end_key: String,
}

/// PD HTTP placement `GroupBundle` (`pd/client/http/types.go:612-617`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
pub struct PdGroupBundle {
    #[serde(default)]
    pub group_id: String,
    #[serde(default)]
    pub group_index: i64,
    #[serde(default)]
    pub group_override: bool,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub rules: Vec<PdPlacementRule>,
}

/// PD HTTP `AffinityGroupState` (`pd/client/http/types.go:725-742`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
pub struct PdAffinityGroupState {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub create_timestamp: u64,
    #[serde(default)]
    pub leader_store_id: u64,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub voter_store_ids: Vec<u64>,
    #[serde(default)]
    pub phase: String,
    #[serde(default)]
    pub range_count: i64,
    #[serde(default)]
    pub region_count: i64,
    #[serde(default)]
    pub affinity_region_count: i64,
}

#[derive(Clone, Debug, Default, Deserialize)]
struct PdAffinityGroupsResponse {
    #[serde(default, deserialize_with = "deserialize_null_default")]
    affinity_groups: BTreeMap<String, Option<PdAffinityGroupState>>,
}

impl PlacementScheduleState {
    /// Parses the raw PD `/pd/api/v1/regions/replicated` string (`region.go:62-71`).
    // glue: PlacementScheduleState decoder for GetReplicationState (D12.15 P1)
    pub fn from_pd_state(state: &str) -> Self {
        match state {
            "REPLICATED" => Self::Scheduled,
            "INPROGRESS" => Self::InProgress,
            "PENDING" | "" => Self::Pending,
            _ => Self::Pending,
        }
    }

    /// Formats the state matching `infosync.PlacementScheduleState.String()`.
    // go: pkg/domain/infosync/region.go PlacementScheduleState.String L1
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Scheduled => "SCHEDULED",
            Self::InProgress => "INPROGRESS",
            Self::Pending => "PENDING",
        }
    }
}

/// PD HTTP `RegionLabel` (`pd/client/http/types.go`, used by `INFORMATION_SCHEMA.ATTRIBUTES`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct PdRegionLabel {
    #[serde(default)]
    pub key: String,
    #[serde(default)]
    pub value: String,
}

/// One element of `PdLabelRule::data` projected to pure Rust (no `serde_json` dependency in
/// `tidb-executor`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PdLabelRuleData {
    pub is_object: bool,
    pub start_key: Option<String>,
    pub end_key: Option<String>,
}

/// PD HTTP `LabelRule` (`pd/client/http/types.go`, used by `INFORMATION_SCHEMA.ATTRIBUTES`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PdLabelRule {
    pub id: String,
    pub labels: Vec<PdRegionLabel>,
    pub rule_type: String,
    pub data: Option<Vec<PdLabelRuleData>>,
}

#[derive(Deserialize)]
struct PdLabelRuleRaw {
    #[serde(default)]
    id: String,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    labels: Vec<PdRegionLabel>,
    #[serde(default)]
    rule_type: String,
    #[serde(default)]
    data: Option<serde_json::Value>,
}

impl PdLabelRule {
    // glue: projects PD label rule raw JSON to pure-Rust PdLabelRule
    fn from_raw(raw: PdLabelRuleRaw) -> Self {
        let data = match raw.data {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::Array(items)) => Some(
                items
                    .into_iter()
                    .map(|item| match item {
                        serde_json::Value::Object(map) => {
                            let val_to_str = |v: &serde_json::Value| -> String {
                                match v {
                                    serde_json::Value::String(s) => s.clone(),
                                    other => other.to_string(),
                                }
                            };
                            PdLabelRuleData {
                                is_object: true,
                                start_key: map.get("start_key").map(val_to_str),
                                end_key: map.get("end_key").map(val_to_str),
                            }
                        }
                        _ => PdLabelRuleData {
                            is_object: false,
                            start_key: None,
                            end_key: None,
                        },
                    })
                    .collect(),
            ),
            Some(_) => Some(Vec::new()),
        };
        Self {
            id: raw.id,
            labels: raw.labels,
            rule_type: raw.rule_type,
            data,
        }
    }
}

/// TableInfo stores the information of a table, partition, or index (`helper.TableInfo`).
#[derive(Clone, Debug)]
pub struct RegionTableInfo {
    pub db: Arc<DBInfo>,
    pub table: Arc<TableInfo>,
    pub is_partition: bool,
    pub partition: Option<PartitionDefinition>,
    pub is_index: bool,
    pub index: Option<Arc<IndexInfo>>,
}

/// Go `withKeyRange` interface for uppercase-hex key-range comparisons.
pub trait WithKeyRange {
    // glue: Go interface method withKeyRange.GetStartKey
    fn get_start_key(&self) -> &str;
    // glue: Go interface method withKeyRange.GetEndKey
    fn get_end_key(&self) -> &str;
}

impl WithKeyRange for PdRegionInfo {
    // glue: pd.RegionInfo.GetStartKey
    fn get_start_key(&self) -> &str {
        &self.start_key
    }
    // glue: pd.RegionInfo.GetEndKey
    fn get_end_key(&self) -> &str {
        &self.end_key
    }
}

/// isIntersecting returns true if x and y intersect.
// go: isIntersecting L1
pub fn is_intersecting<X: WithKeyRange + ?Sized, Y: WithKeyRange + ?Sized>(x: &X, y: &Y) -> bool {
    is_intersecting_key_range(x, y.get_start_key(), y.get_end_key())
}

/// isIntersectingKeyRange returns true if `[start_key, end_key)` intersects with `x`.
// go: isIntersectingKeyRange L1
pub fn is_intersecting_key_range<X: WithKeyRange + ?Sized>(
    x: &X,
    start_key: &str,
    end_key: &str,
) -> bool {
    !is_before_key_range(x, start_key, end_key) && !is_behind_key_range(x, start_key, end_key)
}

/// isBehind returns true if `x` is behind `y`.
// go: isBehind L1
pub fn is_behind<X: WithKeyRange + ?Sized, Y: WithKeyRange + ?Sized>(x: &X, y: &Y) -> bool {
    is_behind_key_range(x, y.get_start_key(), y.get_end_key())
}

/// isBeforeKeyRange returns true if `x` is before `[start_key, end_key)`.
// go: isBeforeKeyRange L1
pub fn is_before_key_range<X: WithKeyRange + ?Sized>(
    x: &X,
    start_key: &str,
    _end_key: &str,
) -> bool {
    !x.get_end_key().is_empty() && x.get_end_key() <= start_key
}

/// isBehindKeyRange returns true if `x` is behind `[start_key, end_key)`.
// go: isBehindKeyRange L1
pub fn is_behind_key_range<X: WithKeyRange + ?Sized>(
    x: &X,
    _start_key: &str,
    end_key: &str,
) -> bool {
    !end_key.is_empty() && x.get_start_key() >= end_key
}

/// TableInfoWithKeyRange stores table or index information with its uppercase-hex key range.
#[derive(Clone, Debug)]
pub struct TableInfoWithKeyRange {
    pub table_info: RegionTableInfo,
    pub start_key: String,
    pub end_key: String,
}

impl TableInfoWithKeyRange {
    /// GetStartKey implements `withKeyRange` interface.
    // go: TableInfoWithKeyRange.GetStartKey L1
    pub fn get_start_key(&self) -> &str {
        &self.start_key
    }

    /// GetEndKey implements `withKeyRange` interface.
    // go: TableInfoWithKeyRange.GetEndKey L1
    pub fn get_end_key(&self) -> &str {
        &self.end_key
    }
}

impl WithKeyRange for TableInfoWithKeyRange {
    // glue: forwards WithKeyRange to TableInfoWithKeyRange::get_start_key
    fn get_start_key(&self) -> &str {
        TableInfoWithKeyRange::get_start_key(self)
    }

    // glue: forwards WithKeyRange to TableInfoWithKeyRange::get_end_key
    fn get_end_key(&self) -> &str {
        TableInfoWithKeyRange::get_end_key(self)
    }
}

/// NewTableWithKeyRange constructs TableInfoWithKeyRange for the given table.
// go: NewTableWithKeyRange L1
pub fn new_table_with_key_range(db: Arc<DBInfo>, table: Arc<TableInfo>) -> TableInfoWithKeyRange {
    new_table_info_with_key_range(db, table, None, None)
}

/// NewIndexWithKeyRange constructs TableInfoWithKeyRange for the given index.
// go: NewIndexWithKeyRange L1
pub fn new_index_with_key_range(
    db: Arc<DBInfo>,
    table: Arc<TableInfo>,
    index: Arc<IndexInfo>,
) -> TableInfoWithKeyRange {
    new_table_info_with_key_range(db, table, None, Some(index))
}

// go: newTableInfoWithKeyRange L1
fn new_table_info_with_key_range(
    db: Arc<DBInfo>,
    table: Arc<TableInfo>,
    partition: Option<PartitionDefinition>,
    index: Option<Arc<IndexInfo>>,
) -> TableInfoWithKeyRange {
    let (sk, ek) = match (&partition, &index) {
        (None, None) => get_table_handle_key_range(table.id),
        (Some(p), None) => get_table_handle_key_range(p.id),
        (None, Some(idx)) => get_table_index_key_range(table.id, idx.id),
        (Some(p), Some(idx)) => get_table_index_key_range(p.id, idx.id),
    };
    let mut enc_sk = Vec::new();
    encode_bytes(&mut enc_sk, &sk);
    let mut enc_ek = Vec::new();
    encode_bytes(&mut enc_ek, &ek);
    TableInfoWithKeyRange {
        table_info: RegionTableInfo {
            db,
            table,
            is_partition: partition.is_some(),
            partition,
            is_index: index.is_some(),
            index,
        },
        start_key: bytes_key_to_hex(&enc_sk),
        end_key: bytes_key_to_hex(&enc_ek),
    }
}

/// Encodes `key` as uppercase hexadecimal (`strings.ToUpper(hex.EncodeToString(key))`).
// go: bytesKeyToHex L1
pub fn bytes_key_to_hex(key: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(key.len() * 2);
    for &b in key {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

/// Projects TiKV's protobuf [`kvrpcpb::MvccGetByKeyResponse`] into the pure-Rust
/// [`MvccGetByKeyResponse`] DTO used by `TIDB_MVCC_INFO` via `tidb_kv::kv::MvccStorage`.
// glue: projects kvrpcpb::MvccGetByKeyResponse to pure-Rust tidb_kv::kv::MvccGetByKeyResponse (N0 rank 5 boundary)
fn encode_upper_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

pub(crate) fn project_mvcc_response(resp: kvrpcpb::MvccGetByKeyResponse) -> MvccGetByKeyResponse {
    MvccGetByKeyResponse {
        error: resp.error,
        info: resp.info.map(|info| MvccInfoDetail {
            lock: info.lock.map(|l| MvccLockDetail {
                op: l.r#type,
                start_ts: l.start_ts,
                primary: l.primary,
                short_value: l.short_value,
                ttl: l.ttl,
                for_update_ts: l.for_update_ts,
                txn_size: l.txn_size,
                use_async_commit: l.use_async_commit,
                secondaries: l.secondaries,
                rollback_ts: l.rollback_ts,
                last_change_ts: l.last_change_ts,
                versions_to_last_change: l.versions_to_last_change,
            }),
            writes: info
                .writes
                .into_iter()
                .map(|w| MvccWriteDetail {
                    op: w.r#type,
                    start_ts: w.start_ts,
                    commit_ts: w.commit_ts,
                    short_value: w.short_value,
                    has_overlapped_rollback: w.has_overlapped_rollback,
                    has_gc_fence: w.has_gc_fence,
                    gc_fence: w.gc_fence,
                    last_change_ts: w.last_change_ts,
                    versions_to_last_change: w.versions_to_last_change,
                })
                .collect(),
            values: info
                .values
                .into_iter()
                .map(|v| MvccValueDetail {
                    start_ts: v.start_ts,
                    value: v.value,
                })
                .collect(),
        }),
    }
}

/// Projects TiKV's protobuf [`kvrpcpb::MvccInfo`] into the pure-Rust [`MvccInfo`] DTO used by
/// lower-rank crates (`tidb-infoschema`, `tidb-domain`) via `tidb_kv::kv::MvccStorage`.
// glue: projects kvrpcpb::MvccInfo to pure-Rust tidb_kv::kv::MvccInfo (N0 rank 5 boundary)
pub(crate) fn project_mvcc_info(info: kvrpcpb::MvccInfo) -> MvccInfo {
    let has_lock = info.lock.is_some();
    let writes = info
        .writes
        .into_iter()
        .map(|w| {
            let write_type = match kvrpcpb::Op::try_from(w.r#type) {
                Ok(kvrpcpb::Op::Put) => MvccWriteType::Put,
                Ok(kvrpcpb::Op::Del) => MvccWriteType::Delete,
                Ok(kvrpcpb::Op::Lock) => MvccWriteType::Lock,
                Ok(kvrpcpb::Op::Rollback) => MvccWriteType::Rollback,
                _ => MvccWriteType::Unknown(w.r#type),
            };
            MvccWrite {
                write_type,
                start_ts: w.start_ts,
                commit_ts: w.commit_ts,
                short_value: w.short_value,
            }
        })
        .collect();
    MvccInfo { has_lock, writes }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::{Arc, OnceLock};

    use parking_lot::Mutex;
    use tidb_base::config::LogConfig;
    use tidb_base::errno;
    use tidb_log::sink::MemorySink;
    use tikv_client::proto::errorpb;

    use super::*;

    type MvccRespResult = Result<kvrpcpb::MvccGetByKeyResponse, tikv_client::Error>;
    type MvccStartTsRespResult = Result<
        (
            tikv_client::RegionWithLeader,
            kvrpcpb::MvccGetByStartTsResponse,
        ),
        tikv_client::Error,
    >;
    type ResolveResult = Result<u64, tikv_client::Error>;

    #[derive(Clone, Debug)]
    struct RecordedResolve {
        lock: kvrpcpb::LockInfo,
        caller_start_ts: u64,
        for_read: bool,
    }

    struct MockBackend {
        mvcc_responses: Mutex<VecDeque<MvccRespResult>>,
        mvcc_start_ts_responses: Mutex<VecDeque<MvccStartTsRespResult>>,
        low_res_ts: Mutex<VecDeque<Result<u64, tikv_client::Error>>>,
        resolve_results: Mutex<VecDeque<ResolveResult>>,
        seen_keys: Mutex<Vec<Vec<u8>>>,
        seen_start_ts_keys: Mutex<Vec<(u64, Vec<u8>)>>,
        seen_resolves: Mutex<Vec<RecordedResolve>>,
        repeat_last_mvcc: bool,
    }

    impl MockBackend {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                mvcc_responses: Mutex::new(VecDeque::new()),
                mvcc_start_ts_responses: Mutex::new(VecDeque::new()),
                low_res_ts: Mutex::new(VecDeque::new()),
                resolve_results: Mutex::new(VecDeque::new()),
                seen_keys: Mutex::new(Vec::new()),
                seen_start_ts_keys: Mutex::new(Vec::new()),
                seen_resolves: Mutex::new(Vec::new()),
                repeat_last_mvcc: false,
            })
        }

        fn push_mvcc(&self, resp: MvccRespResult) {
            self.mvcc_responses.lock().push_back(resp);
        }

        fn push_mvcc_start_ts(&self, resp: MvccStartTsRespResult) {
            self.mvcc_start_ts_responses.lock().push_back(resp);
        }

        fn push_low_res_ts(&self, res: Result<u64, tikv_client::Error>) {
            self.low_res_ts.lock().push_back(res);
        }

        fn push_resolve(&self, res: ResolveResult) {
            self.resolve_results.lock().push_back(res);
        }
    }

    impl MvccBackend for MockBackend {
        fn mvcc_get_by_key<'a>(
            &'a self,
            encoded_key: Vec<u8>,
            _retry_backoff: Backoff,
        ) -> BoxFuture<'a, MvccRespResult> {
            self.seen_keys.lock().push(encoded_key);
            let mut q = self.mvcc_responses.lock();
            let resp = if self.repeat_last_mvcc && q.len() == 1 {
                q.front()
                    .unwrap()
                    .as_ref()
                    .cloned()
                    .map_err(|e| tikv_client::Error::StringError(e.to_string()))
            } else {
                q.pop_front().expect("mock mvcc response queue exhausted")
            };
            Box::pin(async move { resp })
        }

        fn low_resolution_ts_or_refresh(&self) -> BoxFuture<'_, Result<u64, tikv_client::Error>> {
            let res = self
                .low_res_ts
                .lock()
                .pop_front()
                .expect("mock low_res_ts queue exhausted");
            Box::pin(async move { res })
        }

        fn resolve_lock_info<'a>(
            &'a self,
            lock: kvrpcpb::LockInfo,
            caller_start_ts: u64,
            for_read: bool,
            _backoff: Backoff,
        ) -> BoxFuture<'a, ResolveResult> {
            self.seen_resolves.lock().push(RecordedResolve {
                lock,
                caller_start_ts,
                for_read,
            });
            let res = self
                .resolve_results
                .lock()
                .pop_front()
                .expect("mock resolve_lock_info queue exhausted");
            Box::pin(async move { res })
        }

        fn mvcc_get_by_start_ts_in_region<'a>(
            &'a self,
            key: Vec<u8>,
            start_ts: u64,
            _retry_backoff: Backoff,
        ) -> BoxFuture<'a, MvccStartTsRespResult> {
            self.seen_start_ts_keys.lock().push((start_ts, key));
            let res = self
                .mvcc_start_ts_responses
                .lock()
                .pop_front()
                .expect("mock mvcc_start_ts response queue exhausted");
            Box::pin(async move { res })
        }
    }

    fn mock_region(id: u64, start: &[u8], end: &[u8]) -> tikv_client::RegionWithLeader {
        tikv_client::RegionWithLeader::new(
            tikv_client::proto::metapb::Region {
                id,
                start_key: start.to_vec(),
                end_key: end.to_vec(),
                ..Default::default()
            },
            None,
        )
    }

    #[tokio::test]
    async fn get_mvcc_by_start_ts_scans_regions_retries_split_and_handles_empty_or_error() {
        // 1. Region 1 empty -> Region 2 RegionError (split/retry) -> Region 2 hit.
        let b = MockBackend::new();
        b.push_mvcc_start_ts(Ok((
            mock_region(10, b"a", b"m"),
            kvrpcpb::MvccGetByStartTsResponse::default(),
        )));
        b.push_mvcc_start_ts(Ok((
            mock_region(20, b"m", b"z"),
            kvrpcpb::MvccGetByStartTsResponse {
                region_error: Some(Box::new(tikv_client::proto::errorpb::Error {
                    message: "epoch not match".to_owned(),
                    ..Default::default()
                })),
                ..Default::default()
            },
        )));
        b.push_mvcc_start_ts(Ok((
            mock_region(21, b"m", b"s"),
            kvrpcpb::MvccGetByStartTsResponse {
                key: vec![0x74, 0x80, 0x00, 0xab],
                info: Some(kvrpcpb::MvccInfo {
                    writes: vec![kvrpcpb::MvccWrite {
                        start_ts: 99,
                        commit_ts: 100,
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                ..Default::default()
            },
        )));
        let h = Helper::with_backend_and_budget(Arc::clone(&b) as Arc<dyn MvccBackend>, 500);
        let found = h
            .get_mvcc_by_start_ts(99, b"a".to_vec(), b"z".to_vec())
            .await
            .unwrap()
            .expect("should find key in region 21");
        assert_eq!(found.key, "748000AB");
        assert_eq!(found.region_id, 21);
        assert_eq!(found.value.info.as_ref().unwrap().writes.len(), 1);
        assert_eq!(
            *b.seen_start_ts_keys.lock(),
            vec![
                (99, b"a".to_vec()),
                (99, b"m".to_vec()),
                (99, b"m".to_vec()),
            ]
        );

        // 2. Empty result stops when region contains end_key.
        let b2 = MockBackend::new();
        b2.push_mvcc_start_ts(Ok((
            mock_region(10, b"a", b"m"),
            kvrpcpb::MvccGetByStartTsResponse::default(),
        )));
        b2.push_mvcc_start_ts(Ok((
            mock_region(20, b"m", b"z"),
            kvrpcpb::MvccGetByStartTsResponse::default(),
        )));
        let h2 = Helper::with_backend(Arc::clone(&b2) as Arc<dyn MvccBackend>);
        assert!(
            h2.get_mvcc_by_start_ts(99, b"a".to_vec(), b"p".to_vec())
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(b2.seen_start_ts_keys.lock().len(), 2);

        // 3. Empty result with empty end_key stops on last region (reg_end == []).
        let b3 = MockBackend::new();
        b3.push_mvcc_start_ts(Ok((
            mock_region(30, b"", b""),
            kvrpcpb::MvccGetByStartTsResponse::default(),
        )));
        let h3 = Helper::with_backend(Arc::clone(&b3) as Arc<dyn MvccBackend>);
        assert!(
            h3.get_mvcc_by_start_ts(99, b"".to_vec(), Vec::new())
                .await
                .unwrap()
                .is_none()
        );

        // 4. TiKV error string in response returns Err.
        let b4 = MockBackend::new();
        b4.push_mvcc_start_ts(Ok((
            mock_region(40, b"", b""),
            kvrpcpb::MvccGetByStartTsResponse {
                error: "tikv mvcc failure".to_owned(),
                ..Default::default()
            },
        )));
        let h4 = Helper::with_backend(Arc::clone(&b4) as Arc<dyn MvccBackend>);
        let err = h4
            .get_mvcc_by_start_ts(99, b"".to_vec(), Vec::new())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("tikv mvcc failure"), "{err}");
    }

    async fn log_sink() -> (tokio::sync::MutexGuard<'static, ()>, Arc<MemorySink>) {
        static SINK: OnceLock<Arc<MemorySink>> = OnceLock::new();
        let guard = crate::driver::TEST_REDACT_LOCK.lock().await;
        let sink = Arc::clone(SINK.get_or_init(|| {
            let sink = MemorySink::new();
            let cfg = LogConfig {
                level: "warn".to_owned(),
                format: "text".to_owned(),
                disable_timestamp: true,
                disable_error_verbose: true,
                ..LogConfig::default()
            };
            let log_sink = Arc::clone(&sink);
            let _ = tidb_log::init_logger_with_sinks(&cfg, "", log_sink, None);
            sink
        }));
        let _ = sink.take();
        (guard, sink)
    }

    fn sample_write(start_ts: u64, commit_ts: u64, val: &[u8]) -> kvrpcpb::MvccWrite {
        kvrpcpb::MvccWrite {
            r#type: kvrpcpb::Op::Put as i32,
            start_ts,
            commit_ts,
            short_value: val.to_vec(),
            ..Default::default()
        }
    }

    fn sample_lock(start_ts: u64) -> kvrpcpb::MvccLock {
        kvrpcpb::MvccLock {
            r#type: kvrpcpb::Op::Put as i32,
            start_ts,
            primary: b"primary-key".to_vec(),
            ttl: 3000,
            for_update_ts: start_ts + 5,
            txn_size: 4,
            use_async_commit: true,
            secondaries: vec![b"sec-1".to_vec()],
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn normal_writes_return_and_projection() {
        let backend = MockBackend::new();
        backend.push_mvcc(Ok(kvrpcpb::MvccGetByKeyResponse {
            info: Some(kvrpcpb::MvccInfo {
                writes: vec![
                    sample_write(100, 120, b"v2"),
                    kvrpcpb::MvccWrite {
                        r#type: kvrpcpb::Op::Del as i32,
                        start_ts: 80,
                        commit_ts: 90,
                        short_value: b"v1".to_vec(),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }),
            ..Default::default()
        }));

        let helper = Helper::with_backend(backend.clone());
        let resp = helper
            .get_mvcc_by_encoded_key_with_ts(b"mDiff:1", 200)
            .await
            .unwrap();
        assert_eq!(backend.seen_keys.lock().as_slice(), &[b"mDiff:1".to_vec()]);
        assert!(backend.seen_resolves.lock().is_empty());

        let projected = project_mvcc_info(resp.info.unwrap());
        assert!(!projected.has_lock);
        assert_eq!(projected.writes.len(), 2);
        assert_eq!(projected.writes[0].write_type, MvccWriteType::Put);
        assert_eq!(projected.writes[0].start_ts, 100);
        assert_eq!(projected.writes[0].commit_ts, 120);
        assert_eq!(projected.writes[0].short_value, b"v2");
        assert_eq!(projected.writes[1].write_type, MvccWriteType::Delete);
        assert_eq!(projected.writes[1].commit_ts, 90);
    }

    #[tokio::test]
    async fn empty_info_returns_exact_error_and_warns() {
        let (_guard, sink) = log_sink().await;
        redact::init_redact(false);
        let backend = MockBackend::new();
        backend.push_mvcc(Ok(kvrpcpb::MvccGetByKeyResponse {
            info: None,
            ..Default::default()
        }));

        let helper = Helper::with_backend(backend);
        let err = helper
            .get_mvcc_by_encoded_key_with_ts(b"\xab\xcd", 200)
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Invalid mvcc response result, the info field is nil"
        );
        let logs = String::from_utf8(sink.take()).unwrap();
        assert!(
            logs.contains("[\"Invalid mvcc response result, the info field is nil\"]"),
            "unexpected logs: {logs}"
        );
        assert!(logs.contains("[encodeKey=ABCD]"), "unexpected logs: {logs}");
    }

    #[tokio::test]
    async fn non_empty_resp_error_returns_error_and_redacts_warn_log() {
        struct ResetRedact;
        impl Drop for ResetRedact {
            fn drop(&mut self) {
                redact::init_redact(false);
            }
        }
        let (_guard, sink) = log_sink().await;
        redact::init_redact(true);
        let _reset = ResetRedact;
        let backend = MockBackend::new();
        backend.push_mvcc(Ok(kvrpcpb::MvccGetByKeyResponse {
            error: "key not found in region".to_owned(),
            ..Default::default()
        }));

        let helper = Helper::with_backend(backend);
        let err = helper
            .get_mvcc_by_encoded_key_with_ts(b"\xde\xad\xbe\xef", 200)
            .await
            .unwrap_err();
        redact::init_redact(false);

        assert_eq!(err.to_string(), "key not found in region");
        let logs = String::from_utf8(sink.take()).unwrap();
        assert!(
            logs.contains("[\"get MVCC by encoded key failed\"]"),
            "unexpected logs: {logs}"
        );
        assert!(
            logs.contains("[encodeKey=?]"),
            "key must be redacted: {logs}"
        );
        assert!(
            !logs.contains("DEADBEEF"),
            "raw key must not leak when redact is ON: {logs}"
        );
        assert!(
            logs.contains("[error=\"key not found in region\"]"),
            "unexpected logs: {logs}"
        );
    }

    #[tokio::test]
    async fn region_miss_retries_within_budget_and_exhausts_when_persistent() {
        let backend = MockBackend::new();
        backend.push_mvcc(Ok(kvrpcpb::MvccGetByKeyResponse {
            region_error: Some(Box::new(errorpb::Error {
                not_leader: Some(errorpb::NotLeader::default()),
                ..Default::default()
            })),
            ..Default::default()
        }));
        backend.push_mvcc(Ok(kvrpcpb::MvccGetByKeyResponse {
            info: Some(kvrpcpb::MvccInfo {
                writes: vec![sample_write(10, 20, b"ok")],
                ..Default::default()
            }),
            ..Default::default()
        }));

        let helper = Helper::with_backend(backend.clone());
        assert_eq!(helper.max_backoff_ms, MAX_BACKOFF_TIMEOUT_FOR_MVCC_GET);
        let resp = helper
            .get_mvcc_by_encoded_key_with_ts(b"k", 100)
            .await
            .unwrap();
        assert_eq!(backend.seen_keys.lock().len(), 2);
        assert_eq!(resp.info.unwrap().writes[0].commit_ts, 20);

        // Persistent RegionMiss exhausts the time budget and maps to ErrRegionUnavailable.
        let persistent = Arc::new(MockBackend {
            mvcc_responses: Mutex::new(VecDeque::from([Ok(kvrpcpb::MvccGetByKeyResponse {
                region_error: Some(Box::new(errorpb::Error {
                    not_leader: Some(errorpb::NotLeader::default()),
                    ..Default::default()
                })),
                ..Default::default()
            })])),
            low_res_ts: Mutex::new(VecDeque::new()),
            resolve_results: Mutex::new(VecDeque::new()),
            seen_keys: Mutex::new(Vec::new()),
            seen_resolves: Mutex::new(Vec::new()),
            repeat_last_mvcc: true,
            mvcc_start_ts_responses: Mutex::new(VecDeque::new()),
            seen_start_ts_keys: Mutex::new(Vec::new()),
        });
        let helper = Helper::with_backend_and_budget(persistent.clone(), 20);
        let err = helper
            .get_mvcc_by_encoded_key_with_ts(b"k", 100)
            .await
            .unwrap_err();
        assert_eq!(err.code(), errno::ErrRegionUnavailable as isize);
        assert!(persistent.seen_keys.lock().len() > 2);
    }

    #[tokio::test]
    async fn lock_resolved_with_for_read_false_and_backoff_then_refetches_writes() {
        let backend = MockBackend::new();
        // First response has a lock; resolve returns ttl = 5ms -> backoff + re-fetch.
        backend.push_mvcc(Ok(kvrpcpb::MvccGetByKeyResponse {
            info: Some(kvrpcpb::MvccInfo {
                lock: Some(sample_lock(150)),
                writes: vec![sample_write(50, 60, b"old")],
                ..Default::default()
            }),
            ..Default::default()
        }));
        backend.push_low_res_ts(Ok(300));
        backend.push_resolve(Ok(5));

        // Second response still has lock; resolve cleans it (ttl = 0) -> immediate re-fetch.
        backend.push_mvcc(Ok(kvrpcpb::MvccGetByKeyResponse {
            info: Some(kvrpcpb::MvccInfo {
                lock: Some(sample_lock(150)),
                writes: vec![sample_write(50, 60, b"old")],
                ..Default::default()
            }),
            ..Default::default()
        }));
        backend.push_low_res_ts(Ok(300));
        backend.push_resolve(Ok(0));

        // Third response has committed write and no lock.
        backend.push_mvcc(Ok(kvrpcpb::MvccGetByKeyResponse {
            info: Some(kvrpcpb::MvccInfo {
                lock: None,
                writes: vec![sample_write(150, 180, b"new"), sample_write(50, 60, b"old")],
                ..Default::default()
            }),
            ..Default::default()
        }));

        let helper = Helper::with_backend(backend.clone());
        let resp = helper
            .get_mvcc_by_encoded_key_with_ts(b"mDiff:2", 250)
            .await
            .unwrap();
        assert_eq!(backend.seen_keys.lock().len(), 3);
        let resolves = backend.seen_resolves.lock();
        assert_eq!(resolves.len(), 2);
        for rec in resolves.iter() {
            assert!(
                !rec.for_read,
                "lock resolution must disable for_read (ForRead = false, Lite = true)"
            );
            assert_eq!(rec.caller_start_ts, 250);
            assert_eq!(rec.lock.key, b"mDiff:2");
            assert_eq!(rec.lock.primary_lock, b"primary-key");
            assert_eq!(rec.lock.lock_version, 150);
            assert_eq!(rec.lock.lock_ttl, 3000);
            assert_eq!(rec.lock.txn_size, 4);
            assert_eq!(rec.lock.lock_type, kvrpcpb::Op::Put as i32);
            assert!(rec.lock.use_async_commit);
            assert_eq!(rec.lock.lock_for_update_ts, 155);
            assert_eq!(rec.lock.secondaries, vec![b"sec-1".to_vec()]);
        }
        assert_eq!(resp.info.unwrap().writes[0].commit_ts, 180);
    }

    #[tokio::test]
    async fn lock_with_start_ts_larger_than_latest_ts_warns_and_does_not_resolve() {
        let (_guard, sink) = log_sink().await;
        redact::init_redact(false);
        for start_ts in [500_u64, u64::MAX] {
            let backend = MockBackend::new();
            backend.push_mvcc(Ok(kvrpcpb::MvccGetByKeyResponse {
                info: Some(kvrpcpb::MvccInfo {
                    lock: Some(sample_lock(100)),
                    ..Default::default()
                }),
                ..Default::default()
            }));
            backend.push_low_res_ts(Ok(400));

            let helper = Helper::with_backend(backend.clone());
            let err = helper
                .get_mvcc_by_encoded_key_with_ts(b"mSchemaVersionKey", start_ts)
                .await
                .unwrap_err();
            let expected = format!(
                "Snapshot ts={start_ts} is larger than latest allocated ts=400, lock could not be resolved"
            );
            assert_eq!(err.to_string(), expected);
            assert!(
                backend.seen_resolves.lock().is_empty(),
                "must not resolve lock when start_ts > latest_ts"
            );
            let logs = String::from_utf8(sink.take()).unwrap();
            assert!(logs.contains(&expected), "unexpected logs: {logs}");
        }
    }

    #[tokio::test]
    async fn start_ts_zero_skips_lock_resolution() {
        let backend = MockBackend::new();
        backend.push_mvcc(Ok(kvrpcpb::MvccGetByKeyResponse {
            info: Some(kvrpcpb::MvccInfo {
                lock: Some(sample_lock(100)),
                writes: vec![sample_write(50, 60, b"v")],
                ..Default::default()
            }),
            ..Default::default()
        }));

        let helper = Helper::with_backend(backend.clone());
        let resp = helper
            .get_mvcc_by_encoded_key_with_ts(b"k", 0)
            .await
            .unwrap();
        assert!(backend.seen_resolves.lock().is_empty());
        assert!(resp.info.as_ref().unwrap().lock.is_some());
        assert_eq!(resp.info.unwrap().writes[0].commit_ts, 60);
    }

    #[tokio::test]
    async fn get_mvcc_by_encoded_key_skips_lock_resolution_and_projects_all_fields() {
        let backend = MockBackend::new();
        backend.push_mvcc(Ok(kvrpcpb::MvccGetByKeyResponse {
            info: Some(kvrpcpb::MvccInfo {
                lock: Some(kvrpcpb::MvccLock {
                    r#type: kvrpcpb::Op::Lock as i32,
                    start_ts: 101,
                    primary: b"pk".to_vec(),
                    short_value: b"sv".to_vec(),
                    ttl: 3000,
                    for_update_ts: 102,
                    txn_size: 4,
                    use_async_commit: true,
                    secondaries: vec![b"s1".to_vec(), b"s2".to_vec()],
                    rollback_ts: vec![99],
                    last_change_ts: 88,
                    versions_to_last_change: 2,
                }),
                writes: vec![kvrpcpb::MvccWrite {
                    r#type: kvrpcpb::Op::Del as i32,
                    start_ts: 50,
                    commit_ts: 60,
                    short_value: b"wv".to_vec(),
                    has_overlapped_rollback: true,
                    has_gc_fence: true,
                    gc_fence: 70,
                    last_change_ts: 40,
                    versions_to_last_change: 3,
                }],
                values: vec![kvrpcpb::MvccValue {
                    start_ts: 50,
                    value: b"val".to_vec(),
                }],
            }),
            ..Default::default()
        }));

        let helper = Helper::with_backend(backend.clone());
        let resp = helper.get_mvcc_by_encoded_key(b"k_mvcc").await.unwrap();
        assert!(
            backend.seen_resolves.lock().is_empty(),
            "GetMvccByEncodedKey must never resolve locks"
        );
        let projected = project_mvcc_response(resp);
        let info = projected.info.unwrap();
        let lock = info.lock.unwrap();
        assert_eq!(lock.op, kvrpcpb::Op::Lock as i32);
        assert_eq!(lock.start_ts, 101);
        assert_eq!(lock.primary, b"pk");
        assert_eq!(lock.short_value, b"sv");
        assert_eq!(lock.ttl, 3000);
        assert_eq!(lock.for_update_ts, 102);
        assert_eq!(lock.txn_size, 4);
        assert!(lock.use_async_commit);
        assert_eq!(lock.secondaries, vec![b"s1".to_vec(), b"s2".to_vec()]);
        assert_eq!(lock.rollback_ts, vec![99]);
        assert_eq!(lock.last_change_ts, 88);
        assert_eq!(lock.versions_to_last_change, 2);
        let w = &info.writes[0];
        assert_eq!(w.op, kvrpcpb::Op::Del as i32);
        assert_eq!(w.start_ts, 50);
        assert_eq!(w.commit_ts, 60);
        assert_eq!(w.short_value, b"wv");
        assert!(w.has_overlapped_rollback);
        assert!(w.has_gc_fence);
        assert_eq!(w.gc_fence, 70);
        assert_eq!(w.last_change_ts, 40);
        assert_eq!(w.versions_to_last_change, 3);
        assert_eq!(info.values[0].start_ts, 50);
        assert_eq!(info.values[0].value, b"val");
    }

    #[test]
    fn bytes_key_to_hex_and_key_range_predicates() {
        assert_eq!(bytes_key_to_hex(b""), "");
        assert_eq!(bytes_key_to_hex(&[0x00, 0x0a, 0xab, 0xff]), "000AABFF");

        let r_mid = PdRegionInfo {
            id: 1,
            start_key: "10".to_owned(),
            end_key: "20".to_owned(),
            ..PdRegionInfo::default()
        };
        let r_unbounded_end = PdRegionInfo {
            id: 2,
            start_key: "20".to_owned(),
            end_key: String::new(),
            ..PdRegionInfo::default()
        };
        let r_unbounded_both = PdRegionInfo {
            id: 3,
            start_key: String::new(),
            end_key: String::new(),
            ..PdRegionInfo::default()
        };

        assert!(is_before_key_range(&r_mid, "20", "30"));
        assert!(!is_before_key_range(&r_mid, "19", "30"));
        assert!(!is_before_key_range(&r_unbounded_end, "99", ""));

        assert!(is_behind_key_range(&r_mid, "00", "10"));
        assert!(!is_behind_key_range(&r_mid, "00", "11"));
        assert!(!is_behind_key_range(&r_mid, "00", ""));

        assert!(is_intersecting(&r_mid, &r_unbounded_both));
        assert!(!is_intersecting(&r_mid, &r_unbounded_end));
        assert!(is_behind(&r_unbounded_end, &r_mid));
        assert!(!is_behind(&r_mid, &r_unbounded_end));
    }

    #[tokio::test]
    async fn helper_tables_regions_mapping_and_find_table_index_of_region() {
        use tidb_model::{PartitionInfo, StatePublic};
        use tidb_parser::model::CIStr;

        let make_idx = |id: i64, name: &str, global: bool| {
            Arc::new(IndexInfo {
                id,
                name: CIStr::new(name),
                global,
                state: StatePublic,
                ..IndexInfo::default()
            })
        };

        // Table 1: non-partitioned with 1 secondary index.
        let t1 = Arc::new(TableInfo {
            id: 100,
            name: CIStr::new("t1"),
            state: StatePublic,
            indices: Some(vec![make_idx(1, "idx_a", false)]),
            ..TableInfo::default()
        });
        // Table 2: partitioned (p0=201, p1=202) with 1 local index + 1 global index.
        let t2 = Arc::new(TableInfo {
            id: 200,
            name: CIStr::new("t2"),
            state: StatePublic,
            is_common_handle: true,
            indices: Some(vec![
                make_idx(1, "idx_local", false),
                make_idx(2, "idx_global", true),
            ]),
            partition: Some(Box::new(PartitionInfo {
                enable: true,
                definitions: Some(vec![
                    PartitionDefinition {
                        id: 201,
                        name: CIStr::new("p0"),
                        ..PartitionDefinition::default()
                    },
                    PartitionDefinition {
                        id: 202,
                        name: CIStr::new("p1"),
                        ..PartitionDefinition::default()
                    },
                ]),
                ..PartitionInfo::default()
            })),
            ..TableInfo::default()
        });

        let mut db_test = DBInfo {
            id: 1,
            name: CIStr::new("test"),
            state: StatePublic,
            ..DBInfo::default()
        };
        db_test.deprecated.tables = Some(vec![Arc::clone(&t1), Arc::clone(&t2)]);

        let mut builder = tidb_infoschema::new_builder(None, None, tidb_infoschema::new_data());
        builder
            .init_with_db_infos(vec![db_test.clone()], Vec::new(), Vec::new(), 1)
            .await
            .unwrap();
        let is = builder.build(u64::MAX).await;

        let helper = Helper::stateless();

        // FilterMemDBs excludes INFORMATION_SCHEMA / METRICS_SCHEMA / PERFORMANCE_SCHEMA.
        let all = is.all_schemas();
        assert!(all.iter().any(|d| d.name.l == "information_schema"));
        let filtered = helper.filter_mem_dbs(all);
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].name.o, "test");

        // GetTablesInfoWithKeyRange:
        // t1: 1 table handle + 1 index = 2
        // t2: 2 partition handles + 2 local partition indexes + 1 global index (table ID 200) = 5
        // total = 7, strictly sorted by start_key.
        let filter_fn = |dbs: Vec<Arc<DBInfo>>| helper.filter_mem_dbs(dbs);
        let ranges = helper
            .get_tables_info_with_key_range(&is, Some(&filter_fn))
            .await;
        assert_eq!(ranges.len(), 7);
        for w in ranges.windows(2) {
            assert!(w[0].get_start_key() <= w[1].get_start_key());
        }
        let global_idx = ranges
            .iter()
            .find(|r| {
                r.table_info.table.id == 200
                    && r.table_info.is_index
                    && r.table_info.index.as_ref().unwrap().id == 2
            })
            .expect("global index present");
        assert!(!global_idx.table_info.is_partition);
        assert_eq!(
            global_idx.get_start_key(),
            new_index_with_key_range(
                Arc::new(db_test.clone()),
                Arc::clone(&t2),
                make_idx(2, "idx_global", true)
            )
            .get_start_key()
        );
        let t1_range = new_table_with_key_range(Arc::new(db_test), Arc::clone(&t1));
        assert!(ranges.iter().any(|r| {
            !r.table_info.is_index
                && r.table_info.table.id == 100
                && r.get_start_key() == t1_range.get_start_key()
                && r.get_end_key() == t1_range.get_end_key()
        }));

        // GetRegionsTableInfo with 3 regions: one before all tables, one covering t1, one
        // unbounded covering everything remaining (including intersecting regions).
        let regions_info = PdRegionsInfo {
            count: 3,
            regions: vec![
                PdRegionInfo {
                    id: 10,
                    start_key: String::new(),
                    end_key: "00".to_owned(),
                    ..PdRegionInfo::default()
                },
                PdRegionInfo {
                    id: 20,
                    start_key: t1_range.get_start_key().to_owned(),
                    end_key: t1_range.get_end_key().to_owned(),
                    ..PdRegionInfo::default()
                },
                PdRegionInfo {
                    id: 30,
                    start_key: ranges[0].get_start_key().to_owned(),
                    end_key: String::new(),
                    ..PdRegionInfo::default()
                },
            ],
        };
        let mapped = helper
            .get_regions_table_info(&regions_info, &is, Some(&filter_fn))
            .await;
        assert!(mapped[&10].is_empty());
        assert_eq!(mapped[&20].len(), 1);
        assert_eq!(mapped[&20][0].table.name.o, "t1");
        assert!(!mapped[&20][0].is_index);
        assert_eq!(mapped[&30].len(), 7);

        // Empty regions/tables produce empty map.
        assert!(
            helper
                .parse_regions_table_infos(&mut [], &ranges)
                .is_empty()
        );
        let mut r_slice = vec![&regions_info.regions[0]];
        assert!(
            helper
                .parse_regions_table_infos(&mut r_slice, &[])
                .is_empty()
        );

        // FindTableIndexOfRegion: verify partitioned record match formats "t2(p1)" and common
        // handle flag is passed, and secondary index match returns index info.
        struct TargetMatcher {
            want_table_id: i64,
            want_index_id: Option<i64>,
        }
        impl RegionFrameMatcher for TargetMatcher {
            fn get_record_frame(
                &mut self,
                table_id: i64,
                db_name: &str,
                table_name: &str,
                is_common_handle: bool,
            ) -> Option<FrameItem> {
                if self.want_index_id.is_none() && table_id == self.want_table_id {
                    assert!(is_common_handle);
                    return Some(FrameItem {
                        db_name: db_name.to_owned(),
                        table_name: table_name.to_owned(),
                        table_id,
                        is_record: true,
                        ..FrameItem::default()
                    });
                }
                None
            }

            fn get_index_frame(
                &mut self,
                table_id: i64,
                index_id: i64,
                db_name: &str,
                table_name: &str,
                index_name: &str,
            ) -> Option<FrameItem> {
                if self.want_index_id == Some(index_id) && table_id == self.want_table_id {
                    return Some(FrameItem {
                        db_name: db_name.to_owned(),
                        table_name: table_name.to_owned(),
                        table_id,
                        is_record: false,
                        index_name: index_name.to_owned(),
                        index_id,
                        ..FrameItem::default()
                    });
                }
                None
            }
        }

        let mut part_matcher = TargetMatcher {
            want_table_id: 202,
            want_index_id: None,
        };
        let f_part = helper
            .find_table_index_of_region(&is, &mut part_matcher)
            .await
            .expect("partition p1 matched");
        assert_eq!(f_part.db_name, "test");
        assert_eq!(f_part.table_name, "t2(p1)");
        assert_eq!(f_part.table_id, 202);
        assert!(f_part.is_record);

        let mut idx_matcher = TargetMatcher {
            want_table_id: 100,
            want_index_id: Some(1),
        };
        let f_idx = helper
            .find_table_index_of_region(&is, &mut idx_matcher)
            .await
            .expect("t1 index matched");
        assert_eq!(f_idx.table_name, "t1");
        assert_eq!(f_idx.index_name, "idx_a");
        assert_eq!(f_idx.index_id, 1);
        assert!(!f_idx.is_record);
    }

    #[tokio::test]
    async fn csd2a_try_get_pd_http_client_get_pd_addr_and_regions_merge() {
        use tidb_kv::diag::{
            DiagHttpResponse, DiagLockWaitEntry, DiagLogStream, DiagPdMembers, DiagRegionInfo,
            DiagResourceGroup, DiagSearchLogRequest, DiagServerInfoItem, DiagStoreMeta,
        };
        use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
        use tidb_kv::version::Version;

        struct MockDiagStore {
            urls: Vec<String>,
            responses: Mutex<HashMap<String, DiagHttpResponse>>,
            seen_paths: Mutex<Vec<String>>,
            expose_diag: bool,
        }

        impl DiagStorage for MockDiagStore {
            fn get_all_stores(&self, _: bool) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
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
                let urls = self.urls.clone();
                Box::pin(async move { Ok(urls) })
            }
            fn pd_http_get<'a>(
                &'a self,
                path: &'a str,
                headers: &'a [(&'a str, &'a str)],
                _body: Option<&'a [u8]>,
                _timeout: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                assert!(
                    headers.contains(&("X-Caller-ID", "tidb-store-helper")),
                    "expected X-Caller-ID header, got {headers:?}"
                );
                self.seen_paths.lock().push(path.to_owned());
                let resp = self
                    .responses
                    .lock()
                    .get(path)
                    .cloned()
                    .unwrap_or(DiagHttpResponse {
                        status: 404,
                        body: b"not found".to_vec(),
                    });
                Box::pin(async move { Ok(resp) })
            }
            fn http_get_node<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                Box::pin(async { Err(errors::new("unused")) })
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

        impl Storage for MockDiagStore {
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
                "mock-diag".to_owned()
            }
            fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
                Box::pin(async { Ok(Version { ver: 1 }) })
            }
            fn name(&self) -> String {
                "mock-diag".to_owned()
            }
            fn describe(&self) -> String {
                "mock-diag".to_owned()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
            fn diag_storage(&self) -> Option<&dyn DiagStorage> {
                self.expose_diag.then_some(self as &dyn DiagStorage)
            }
        }

        // 1. No diag_storage -> "pd http client unavailable" / "not implemented".
        let no_diag = Arc::new(MockDiagStore {
            urls: Vec::new(),
            responses: Mutex::new(HashMap::new()),
            seen_paths: Mutex::new(Vec::new()),
            expose_diag: false,
        });
        let h_no_diag = Helper::from_storage(no_diag);
        assert_eq!(
            h_no_diag
                .try_get_pd_http_client()
                .err()
                .unwrap()
                .to_string(),
            "pd http client unavailable"
        );
        assert_eq!(
            h_no_diag.get_pd_addr().await.unwrap_err().to_string(),
            "not implemented"
        );

        // 2. Empty PD URLs -> "pd unavailable".
        let empty_pd = Arc::new(MockDiagStore {
            urls: Vec::new(),
            responses: Mutex::new(HashMap::new()),
            seen_paths: Mutex::new(Vec::new()),
            expose_diag: true,
        });
        assert_eq!(
            Helper::from_storage(empty_pd)
                .get_pd_addr()
                .await
                .unwrap_err()
                .to_string(),
            "pd unavailable"
        );

        // 3. Working PD HTTP client + query escaping + non-200 error + RegionsInfo::merge.
        let mut responses = HashMap::new();
        responses.insert(
            "/pd/api/v1/stores".to_owned(),
            DiagHttpResponse {
                status: 200,
                body: br#"{"count":1,"stores":[{"store":{"id":1,"address":"127.0.0.1:20160","state":0,"state_name":"Up","version":"8.5.8","labels":null},"status":{"capacity":"10GiB","available":"8GiB","leader_count":2,"leader_weight":1,"leader_score":2,"leader_size":10,"region_count":3,"region_weight":1,"region_score":3,"region_size":20,"start_ts":"2026-12-18T01:02:03Z","last_heartbeat_ts":"2026-12-18T01:03:04Z","uptime":"1m"}}]}"#.to_vec(),
            },
        );
        responses.insert(
            "/pd/api/v1/region/key/a%FF+b".to_owned(),
            DiagHttpResponse {
                status: 200,
                body: br#"{"id":5,"start_key":"7480","end_key":"7481"}"#.to_vec(),
            },
        );
        responses.insert(
            "/pd/api/v1/regions/key?key=t%80&end_key=t%81&limit=-1".to_owned(),
            DiagHttpResponse {
                status: 200,
                body: br#"{"count":1,"regions":[{"id":5,"start_key":"7480","end_key":"7481","peers":null}]}"#.to_vec(),
            },
        );
        let mock = Arc::new(MockDiagStore {
            urls: vec!["http://127.0.0.1:2379".to_owned()],
            responses: Mutex::new(responses),
            seen_paths: Mutex::new(Vec::new()),
            expose_diag: true,
        });
        let h = Helper::from_storage(Arc::clone(&mock) as Arc<dyn Storage>);
        assert_eq!(
            h.get_pd_addr().await.unwrap(),
            vec!["http://127.0.0.1:2379"]
        );
        let cli = h.try_get_pd_http_client().unwrap();
        let stores = cli.get_stores().await.unwrap();
        assert_eq!(stores.stores.len(), 1);
        assert_eq!(stores.stores[0].store.labels, None);
        let reg = cli
            .get_region_by_key(&[b'a', 0xff, b' ', b'b'])
            .await
            .unwrap();
        assert_eq!(reg.id, 5);
        let regs = cli
            .get_regions_by_key_range(&[b't', 0x80], &[b't', 0x81], -1)
            .await
            .unwrap();
        assert_eq!(regs.regions.len(), 1);
        assert!(
            cli.get_regions()
                .await
                .unwrap_err()
                .to_string()
                .contains("status 404")
        );

        let merged = PdRegionsInfo::merge(
            Some(PdRegionsInfo {
                count: 1,
                regions: vec![PdRegionInfo {
                    id: 9,
                    ..PdRegionInfo::default()
                }],
            }),
            Some(PdRegionsInfo {
                count: 2,
                regions: vec![
                    PdRegionInfo {
                        id: 2,
                        ..PdRegionInfo::default()
                    },
                    PdRegionInfo {
                        id: 9,
                        start_key: "AA".to_owned(),
                        ..PdRegionInfo::default()
                    },
                ],
            }),
        );
        assert_eq!(merged.count, 2);
        assert_eq!(merged.regions[0].id, 2);
        assert_eq!(merged.regions[1].id, 9);
        assert_eq!(merged.regions[1].start_key, "AA");
    }

    #[tokio::test]
    async fn csd2b_pd_http_region_peers_and_storage_stats_helpers() {
        use std::collections::HashMap;
        use tidb_kv::diag::{
            DiagHttpResponse, DiagLockWaitEntry, DiagLogStream, DiagPdMembers, DiagRegionInfo,
            DiagResourceGroup, DiagSearchLogRequest, DiagServerInfoItem, DiagStorage,
            DiagStoreMeta,
        };
        use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
        use tidb_kv::version::Version;

        struct MockCsd2bDiagStore {
            responses: Mutex<HashMap<String, DiagHttpResponse>>,
            seen_paths: Mutex<Vec<String>>,
        }

        impl DiagStorage for MockCsd2bDiagStore {
            fn get_all_stores(&self, _: bool) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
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
                Box::pin(async { Ok(vec!["http://127.0.0.1:2379".to_owned()]) })
            }
            fn pd_http_get<'a>(
                &'a self,
                path: &'a str,
                _headers: &'a [(&'a str, &'a str)],
                _body: Option<&'a [u8]>,
                _timeout: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                self.seen_paths.lock().push(path.to_owned());
                let resp = self
                    .responses
                    .lock()
                    .get(path)
                    .cloned()
                    .unwrap_or(DiagHttpResponse {
                        status: 404,
                        body: b"not found".to_vec(),
                    });
                Box::pin(async move { Ok(resp) })
            }
            fn http_get_node<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                Box::pin(async { Err(errors::new("unused")) })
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

        impl Storage for MockCsd2bDiagStore {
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
                "mock-csd2b-diag".to_owned()
            }
            fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
                Box::pin(async { Ok(Version { ver: 1 }) })
            }
            fn name(&self) -> String {
                "mock-csd2b-diag".to_owned()
            }
            fn describe(&self) -> String {
                "mock-csd2b-diag".to_owned()
            }
            fn get_min_safe_ts(&self, _: &str) -> u64 {
                0
            }
            fn diag_storage(&self) -> Option<&dyn DiagStorage> {
                Some(self)
            }
        }

        let encode_stats_path = |prefix: tidb_kv::Key, only_count: bool| -> String {
            let end_key = prefix.clone().prefix_next();
            let mut sk = Vec::new();
            encode_bytes(&mut sk, &prefix);
            let mut ek = Vec::new();
            encode_bytes(&mut ek, &end_key);
            let start_escaped = String::from_utf8_lossy(&query_escape(&sk)).into_owned();
            let end_escaped = String::from_utf8_lossy(&query_escape(&ek)).into_owned();
            if only_count {
                format!(
                    "/pd/api/v1/stats/region?start_key={start_escaped}&end_key={end_escaped}&count"
                )
            } else {
                format!("/pd/api/v1/stats/region?start_key={start_escaped}&end_key={end_escaped}")
            }
        };

        let table_path = encode_stats_path(encode_table_prefix(100), false);
        let record_path = encode_stats_path(gen_table_record_prefix(100), false);
        let count_path = "/pd/api/v1/stats/region?start_key=a&end_key=b&count".to_owned();

        let mut responses = HashMap::new();
        responses.insert(
            "/pd/api/v1/region/id/42".to_owned(),
            DiagHttpResponse {
                status: 200,
                body: br#"{"id":42,"peers":[{"id":43,"store_id":1,"is_learner":false}],"leader":{"id":43,"store_id":1}}"#.to_vec(),
            },
        );
        responses.insert(
            "/pd/api/v1/regions/store/7".to_owned(),
            DiagHttpResponse {
                status: 200,
                body: br#"{"count":1,"regions":[{"id":42,"peers":[{"id":43,"store_id":7}]}]}"#
                    .to_vec(),
            },
        );
        responses.insert(
            table_path.clone(),
            DiagHttpResponse {
                status: 200,
                body: br#"{"count":3,"empty_count":1,"storage_size":12,"storage_keys":456,"store_leader_count":{"1":2,"2":1},"store_peer_count":{"1":3,"2":3,"3":3}}"#.to_vec(),
            },
        );
        responses.insert(
            record_path.clone(),
            DiagHttpResponse {
                status: 200,
                body: br#"{"count":1,"empty_count":0,"storage_size":5,"storage_keys":100,"store_leader_count":null,"store_peer_count":null}"#.to_vec(),
            },
        );
        responses.insert(
            count_path.clone(),
            DiagHttpResponse {
                status: 200,
                body: br#"{"count":9}"#.to_vec(),
            },
        );
        responses.insert(
            "/pd/api/v1/config/region-label/rules".to_owned(),
            DiagHttpResponse {
                status: 200,
                body: br#"[{"id":"schema/test/t1","labels":[{"key":"merge_option","value":"allow"},{"key":"db","value":"test"},{"key":"table","value":"t1"}],"rule_type":"key-range","data":[{"start_key":"7480000000000000ff395f720000000000fa","end_key":"7480000000000000ff3a5f720000000000fa"}]}]"#.to_vec(),
            },
        );

        let mock = Arc::new(MockCsd2bDiagStore {
            responses: Mutex::new(responses),
            seen_paths: Mutex::new(Vec::new()),
        });
        let h = Helper::from_storage(Arc::clone(&mock) as Arc<dyn Storage>);
        let cli = h.try_get_pd_http_client().unwrap();

        let region = cli.get_region_by_id(42).await.unwrap();
        assert_eq!(region.id, 42);
        assert_eq!(region.peers.len(), 1);

        let by_store = cli.get_regions_by_store_id(7).await.unwrap();
        assert_eq!(by_store.count, 1);
        assert_eq!(by_store.regions[0].peers[0].store_id, 7);

        let only_cnt = cli
            .get_region_status_by_key_range(b"a", b"b", true)
            .await
            .unwrap();
        assert_eq!(only_cnt.count, 9);

        let full_stats = h.get_pd_region_stats(100, false).await.unwrap();
        assert_eq!(full_stats.count, 3);
        assert_eq!(full_stats.empty_count, 1);
        assert_eq!(full_stats.storage_size, 12);
        assert_eq!(full_stats.storage_keys, 456);
        assert_eq!(full_stats.store_peer_count.values().sum::<i64>(), 9);

        let rec_stats = h.get_pd_region_stats(100, true).await.unwrap();
        assert_eq!(rec_stats.count, 1);
        assert_eq!(rec_stats.storage_size, 5);
        assert!(rec_stats.store_peer_count.is_empty());

        let label_rules = cli.get_all_region_label_rules().await.unwrap();
        assert_eq!(label_rules.len(), 1);
        assert_eq!(label_rules[0].id, "schema/test/t1");
        assert_eq!(label_rules[0].rule_type, "key-range");
        assert_eq!(label_rules[0].labels.len(), 3);
        assert_eq!(
            label_rules[0].data.as_ref().unwrap()[0]
                .start_key
                .as_deref(),
            Some("7480000000000000ff395f720000000000fa")
        );

        let seen = mock.seen_paths.lock().clone();
        assert_eq!(
            seen,
            vec![
                "/pd/api/v1/region/id/42".to_owned(),
                "/pd/api/v1/regions/store/7".to_owned(),
                count_path,
                table_path,
                record_path,
                "/pd/api/v1/config/region-label/rules".to_owned(),
            ]
        );
    }

    #[tokio::test]
    async fn pd_http_replicated_distribution_and_scheduler_config() {
        use parking_lot::Mutex;
        use tidb_kv::diag::{
            DiagHttpResponse, DiagLockWaitEntry, DiagLogStream, DiagPdMembers, DiagRegionInfo,
            DiagResourceGroup, DiagSearchLogRequest, DiagServerInfoItem, DiagStoreMeta,
        };
        use tidb_kv::kv::KvFuture;

        struct MockPdHttpDiag {
            responses: HashMap<String, DiagHttpResponse>,
            seen_paths: Mutex<Vec<String>>,
        }

        impl DiagStorage for MockPdHttpDiag {
            fn get_all_stores(&self, _: bool) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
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
                Box::pin(async { Ok(vec!["http://127.0.0.1:2379".to_owned()]) })
            }
            fn pd_http_get<'a>(
                &'a self,
                path: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                self.seen_paths.lock().push(path.to_owned());
                let resp = self
                    .responses
                    .get(path)
                    .cloned()
                    .unwrap_or_else(|| DiagHttpResponse {
                        status: 404,
                        body: format!("missing {path}").into_bytes(),
                    });
                Box::pin(async move { Ok(resp) })
            }
            fn http_get_node<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                Box::pin(async { Err(errors::new("unused")) })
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

        let start = b"\x74\x80\x00\x01";
        let end = b"\x74\x80\x00\x02";
        let repl_path =
            "/pd/api/v1/regions/replicated?startKey=74800001&endKey=74800002".to_owned();
        let start_esc = String::from_utf8_lossy(&query_escape(start)).into_owned();
        let end_esc = String::from_utf8_lossy(&query_escape(end)).into_owned();
        let dist_path = format!(
            "/pd/api/v1/stats/region?use_hot&start_key={start_esc}&end_key={end_esc}&engine="
        );
        let sched_path = "/pd/api/v1/scheduler-config/balance-range-scheduler/list".to_owned();
        let sched_empty_path = "/pd/api/v1/scheduler-config/empty-scheduler/list".to_owned();

        let mut responses = HashMap::new();
        responses.insert(
            repl_path.clone(),
            DiagHttpResponse {
                status: 200,
                body: br#""REPLICATED""#.to_vec(),
            },
        );
        responses.insert(
            dist_path.clone(),
            DiagHttpResponse {
                status: 200,
                body: br#"{
                    "count": 3,
                    "store_peer_count": {"2": 3, "1": 2},
                    "store_leader_count": {"2": 1, "1": 2},
                    "store_engine": {"2": "tikv", "1": "tikv"},
                    "store_write_bytes": {"1": 100, "2": 200},
                    "store_write_keys": {"1": 10, "2": 20},
                    "store_write_query": {"1": 1, "2": 2},
                    "store_leader_read_bytes": {"1": 300},
                    "store_leader_read_keys": {"1": 30},
                    "store_leader_read_query": {"1": 3},
                    "store_peer_read_bytes": {"2": 400},
                    "store_peer_read_keys": {"2": 40},
                    "store_peer_read_query": {"2": 4}
                }"#
                .to_vec(),
            },
        );
        responses.insert(
            sched_path.clone(),
            DiagHttpResponse {
                status: 200,
                body: br#"[
                    {
                        "job-id": 42,
                        "alias": "test.t1.",
                        "engine": "tikv",
                        "rule": "leader-scatter",
                        "status": "running",
                        "timeout": 3600000000000,
                        "create": "2026-12-22T01:02:03Z",
                        "start": "2026-12-22T01:02:05+08:00"
                    }
                ]"#
                .to_vec(),
            },
        );
        responses.insert(
            sched_empty_path.clone(),
            DiagHttpResponse {
                status: 200,
                body: br#"null"#.to_vec(),
            },
        );

        let diag = MockPdHttpDiag {
            responses,
            seen_paths: Mutex::new(Vec::new()),
        };
        let cli = PdHttpHelperClient::from_diag(&diag);

        let raw_state = cli
            .get_regions_replicated_state_by_key_range(start, end)
            .await
            .unwrap();
        assert_eq!(raw_state, "REPLICATED");
        assert_eq!(
            PlacementScheduleState::from_pd_state(&raw_state).as_str(),
            "SCHEDULED"
        );
        assert_eq!(
            PlacementScheduleState::from_pd_state("INPROGRESS").as_str(),
            "INPROGRESS"
        );
        assert_eq!(
            PlacementScheduleState::from_pd_state("PENDING").as_str(),
            "PENDING"
        );
        assert_eq!(
            PlacementScheduleState::from_pd_state("").as_str(),
            "PENDING"
        );

        let dists = cli
            .get_region_distribution_by_key_range(start, end, "")
            .await
            .unwrap();
        assert_eq!(dists.len(), 2);
        // Deterministic ascending store_id order.
        assert_eq!(dists[0].store_id, 1);
        assert_eq!(dists[0].engine_type, "tikv");
        assert_eq!(dists[0].region_leader_count, 2);
        assert_eq!(dists[0].region_peer_count, 2);
        assert_eq!(dists[0].region_write_bytes, 100);
        assert_eq!(dists[0].region_leader_read_bytes, 300);
        assert_eq!(dists[1].store_id, 2);
        assert_eq!(dists[1].region_peer_count, 3);
        assert_eq!(dists[1].region_peer_read_bytes, 400);

        let jobs = cli
            .get_distribution_jobs("balance-range-scheduler")
            .await
            .unwrap();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].job_id, 42);
        assert_eq!(jobs[0].alias, "test.t1.");
        assert_eq!(jobs[0].timeout, 3_600_000_000_000);
        assert_eq!(jobs[0].create.as_deref(), Some("2026-12-22T01:02:03Z"));
        assert_eq!(jobs[0].start.as_deref(), Some("2026-12-22T01:02:05+08:00"));
        assert_eq!(jobs[0].finish, None);

        let empty_jobs = cli.get_distribution_jobs("empty-scheduler").await.unwrap();
        assert!(empty_jobs.is_empty());

        // HTTP 404 (e.g. balance-range-scheduler not yet registered on PD) returns Ok(empty),
        // matching Go `infosync.pdResponseHandler` (`pkg/domain/infosync/info.go:573-576`).
        let not_found_jobs = cli
            .get_distribution_jobs("unregistered-scheduler")
            .await
            .unwrap();
        assert!(not_found_jobs.is_empty());

        assert!(parse_distribution_jobs_value(&serde_json::json!([123])).is_err());

        let bundle_path = "/pd/api/v1/config/placement-rule/TiDB_META".to_owned();
        let affinity_path = "/pd/api/v2/affinity-groups".to_owned();
        let mut placement_affinity_responses = HashMap::new();
        placement_affinity_responses.insert(
            bundle_path.clone(),
            DiagHttpResponse {
                status: 200,
                body: br#"{"group_id":"TiDB_META","group_index":20,"group_override":true,"rules":[{"group_id":"TiDB_META","id":"my_pol_rule_0","start_key":"","end_key":""}]}"#.to_vec(),
            },
        );
        placement_affinity_responses.insert(
            affinity_path.clone(),
            DiagHttpResponse {
                status: 200,
                body: br#"{"affinity_groups":{"_tidb_t_10":{"id":"_tidb_t_10","leader_store_id":1,"voter_store_ids":[1,2,3],"phase":"stable","region_count":4,"affinity_region_count":4},"_tidb_t_null":null}}"#.to_vec(),
            },
        );
        let diag2 = MockPdHttpDiag {
            responses: placement_affinity_responses,
            seen_paths: Mutex::new(Vec::new()),
        };
        let cli2 = PdHttpHelperClient::from_diag(&diag2);
        let bundle = cli2
            .get_placement_rule_bundle_by_group("TiDB_META")
            .await
            .unwrap();
        assert_eq!(bundle.group_id, "TiDB_META");
        assert_eq!(bundle.rules.len(), 1);
        assert_eq!(bundle.rules[0].id, "my_pol_rule_0");
        let missing_bundle = cli2
            .get_placement_rule_bundle_by_group("TiDB_GLOBAL")
            .await
            .unwrap();
        assert!(missing_bundle.rules.is_empty());
        let groups = cli2.get_all_affinity_groups().await.unwrap();
        assert_eq!(groups.len(), 1);
        assert!(!groups.contains_key("_tidb_t_null"));
        assert_eq!(groups["_tidb_t_10"].leader_store_id, 1);
        assert_eq!(groups["_tidb_t_10"].voter_store_ids, vec![1, 2, 3]);
        assert_eq!(groups["_tidb_t_10"].phase, "stable");

        let seen = diag.seen_paths.lock().clone();
        assert_eq!(
            seen,
            vec![
                repl_path,
                dist_path,
                sched_path,
                sched_empty_path,
                "/pd/api/v1/scheduler-config/unregistered-scheduler/list".to_owned(),
            ]
        );
    }

    #[tokio::test]
    async fn pd_http_infosync_non_200_returns_err_http_service_error_8243_with_raw_body() {
        use tidb_kv::diag::{
            DiagHttpResponse, DiagLockWaitEntry, DiagLogStream, DiagPdMembers, DiagRegionInfo,
            DiagResourceGroup, DiagSearchLogRequest, DiagServerInfoItem, DiagStoreMeta,
        };
        use tidb_kv::kv::KvFuture;

        struct MockDiag {
            responses: HashMap<String, DiagHttpResponse>,
        }
        impl DiagStorage for MockDiag {
            fn get_all_stores(&self, _: bool) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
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
                Box::pin(async { Ok(vec!["http://127.0.0.1:2379".to_owned()]) })
            }
            fn pd_http_get<'a>(
                &'a self,
                path: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                let resp = self
                    .responses
                    .get(path)
                    .cloned()
                    .unwrap_or(DiagHttpResponse {
                        status: 404,
                        body: b"not found\n".to_vec(),
                    });
                Box::pin(async move { Ok(resp) })
            }
            fn http_get_node<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                Box::pin(async { Err(errors::new("unused")) })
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

        let mut responses = HashMap::new();
        responses.insert(
            "/pd/api/v1/scheduler-config/broken-500/list".to_owned(),
            DiagHttpResponse {
                status: 500,
                body: b"pd internal error\n".to_vec(),
            },
        );
        responses.insert(
            "/pd/api/v1/config/placement-rule/broken-503".to_owned(),
            DiagHttpResponse {
                status: 503,
                body: b"service unavailable".to_vec(),
            },
        );
        responses.insert(
            "/pd/api/v2/affinity-groups".to_owned(),
            DiagHttpResponse {
                status: 500,
                body: b"affinity backend down\n".to_vec(),
            },
        );
        responses.insert(
            "/pd/api/v1/scheduler-config/precond-412/list".to_owned(),
            DiagHttpResponse {
                status: 412,
                body: b"precondition failed".to_vec(),
            },
        );

        let diag = MockDiag { responses };
        let cli = PdHttpHelperClient::from_diag(&diag);

        // 404 and 412 continue to return zero value with no error.
        assert!(
            cli.get_distribution_jobs("missing-404")
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            cli.get_distribution_jobs("precond-412")
                .await
                .unwrap()
                .is_empty()
        );

        // 500 returns Go ErrHTTPServiceError (8243) with raw untrimmed body.
        let err500 = cli.get_scheduler_config("broken-500").await.unwrap_err();
        let sql500 = tidb_base::terror::to_sql_error(&err500);
        assert_eq!(sql500.code, tidb_base::errno::ErrHTTPServiceError);
        assert_eq!(sql500.message, b"pd internal error\n");
        assert_eq!(err500.to_string(), "[domain:8243]pd internal error\n");

        // 503 on placement bundle returns 8243 with exact body.
        let err503 = cli
            .get_placement_rule_bundle_by_group("broken-503")
            .await
            .unwrap_err();
        let sql503 = tidb_base::terror::to_sql_error(&err503);
        assert_eq!(sql503.code, tidb_base::errno::ErrHTTPServiceError);
        assert_eq!(sql503.message, b"service unavailable");
        assert_eq!(err503.to_string(), "[domain:8243]service unavailable");

        // 500 on affinity groups returns 8243 with exact body.
        let err_aff = cli.get_all_affinity_groups().await.unwrap_err();
        let sql_aff = tidb_base::terror::to_sql_error(&err_aff);
        assert_eq!(sql_aff.code, tidb_base::errno::ErrHTTPServiceError);
        assert_eq!(sql_aff.message, b"affinity backend down\n");
    }

    #[test]
    fn pd_affinity_groups_response_deserializes_null_entries_and_null_map() {
        let resp: PdAffinityGroupsResponse = serde_json::from_str(
            r#"{"affinity_groups":{"_tidb_t_10":{"id":"_tidb_t_10","leader_store_id":2,"voter_store_ids":null,"phase":"pending"},"_tidb_t_null":null}}"#,
        )
        .unwrap();
        let filtered: BTreeMap<String, PdAffinityGroupState> = resp
            .affinity_groups
            .into_iter()
            .filter_map(|(k, v)| v.map(|s| (k, s)))
            .collect();
        assert_eq!(filtered.len(), 1);
        assert!(!filtered.contains_key("_tidb_t_null"));
        assert_eq!(filtered["_tidb_t_10"].leader_store_id, 2);
        assert!(filtered["_tidb_t_10"].voter_store_ids.is_empty());

        let null_map: PdAffinityGroupsResponse =
            serde_json::from_str(r#"{"affinity_groups":null}"#).unwrap();
        assert!(null_map.affinity_groups.is_empty());
    }

    #[test]
    fn new_frame_item_from_region_key_decodes_common_handle_index_values() {
        use tidb_codec::codec::encode_key;
        use tidb_kv::key::{Handle, new_common_handle};
        use tidb_tablecodec::tablecodec::encode_record_key;
        use tidb_types::datum::{new_int_datum, new_string_datum};

        let mut encoded = Vec::new();
        encode_key(
            &tidb_base::gostd::time::utc(),
            &mut encoded,
            &[new_string_datum(b"hello"), new_int_datum(42)],
        )
        .unwrap();
        let ch = Handle::Common(Arc::new(new_common_handle(encoded).unwrap()));
        let rec_prefix = gen_table_record_prefix(123);
        let rec_key = encode_record_key(&rec_prefix.0, &ch);

        let frame = new_frame_item_from_region_key(&rec_key.0).unwrap();
        assert!(frame.is_record);
        assert_eq!(frame.table_id, 123);
        assert_eq!(frame.index_name, "PRIMARY");
        assert_eq!(frame.index_values, vec!["hello", "42"]);
    }

    #[tokio::test]
    async fn fetch_history_hot_regions_non_200_includes_canonical_reason() {
        use tidb_kv::diag::{
            DiagHttpResponse, DiagLockWaitEntry, DiagLogStream, DiagPdMembers, DiagRegionInfo,
            DiagResourceGroup, DiagSearchLogRequest, DiagServerInfoItem, DiagStorage,
            DiagStoreMeta,
        };
        use tidb_kv::kv::KvFuture;

        struct StatusMockDiag(u16);
        impl DiagStorage for StatusMockDiag {
            fn get_all_stores(&self, _: bool) -> KvFuture<'_, Vec<DiagStoreMeta>> {
                Box::pin(async { Ok(Vec::new()) })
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
                Box::pin(async { Ok(Vec::new()) })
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
                _: &'a str,
                _: &'a str,
                _: &'a [(&'a str, &'a str)],
                _: Option<&'a [u8]>,
                _: Duration,
            ) -> KvFuture<'a, DiagHttpResponse> {
                let status = self.0;
                Box::pin(async move {
                    Ok(DiagHttpResponse {
                        status,
                        body: Vec::new(),
                    })
                })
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

        let err = fetch_history_hot_regions_from_node(
            &StatusMockDiag(404),
            "10.0.0.1:2379",
            &HistoryHotRegionsRequest::default(),
        )
        .await
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "request http://10.0.0.1:2379/pd/api/v1/hotspot/regions/history failed: 404 Not Found"
        );
    }
}
