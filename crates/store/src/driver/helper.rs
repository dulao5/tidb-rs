//! go-file: pkg/store/helper/helper.go
//!
//! TiKV MVCC helper (`NewHelper`, `Helper.GetMvccByEncodedKey`, and
//! `Helper.GetMvccByEncodedKeyWithTS`, D07.1 Part 2b + D08.9 MISC5b-2) and pure key-range /
//! region-to-table mapping helpers (`D12.13` `CSD1`).
//!
//! Region routing, `RegionMiss` retries, single-lock resolution (`ForRead = false, Lite = true`),
//! and low-resolution TSO caching are provided by `dulao5/client-rust` (`ADR 0008`, `CR-PR2`).

use std::collections::HashMap;
use std::sync::Arc;

use futures::future::BoxFuture;
use tidb_base::{Error, errors, redact};
use tidb_codec::bytes::encode_bytes;
use tidb_infoschema::InfoSchemaV2;
use tidb_infoschema::infoschema_v2::Ctx;
use tidb_infoschema::metadef::is_mem_db;
use tidb_kv::kv::{
    MvccGetByKeyResponse, MvccInfo, MvccInfoDetail, MvccLockDetail, MvccValueDetail, MvccWrite,
    MvccWriteDetail, MvccWriteType,
};
use tidb_model::{DBInfo, IndexInfo, PartitionDefinition, TableInfo};
use tidb_tablecodec::tablecodec::{get_table_handle_key_range, get_table_index_key_range};
use tikv_client::metrics::BackoffType;
use tikv_client::proto::kvrpcpb;
use tikv_client::{Backoff, TimestampExt};

use super::TikvStore;
use super::error::to_tidb_err;
use super::tikv::KVStore;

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
}

/// Helper is a middleware to get MVCC information from TiKV (`pkg/store/helper/helper.go`).
pub struct Helper {
    backend: Option<Arc<dyn MvccBackend>>,
    max_backoff_ms: u64,
}

/// NewHelper gets a Helper from Storage.
// go: NewHelper L2 (wraps TikvStore's client-rust KVStore instead of Go Storage and RegionCache; ADR 0008)
pub fn new_helper(store: &TikvStore) -> Helper {
    Helper {
        backend: Some(Arc::clone(store.kv_store()) as Arc<dyn MvccBackend>),
        max_backoff_ms: MAX_BACKOFF_TIMEOUT_FOR_MVCC_GET,
    }
}

impl Helper {
    /// Creates a [`Helper`] without a live TiKV MVCC backend for pure key-range and schema
    /// mapping operations (`FilterMemDBs`, `GetTablesInfoWithKeyRange`, `ParseRegionsTableInfos`,
    /// `GetRegionsTableInfo`, `FindTableIndexOfRegion`).
    // glue: stateless Helper constructor for pure key-range helpers (D12.13 CSD1)
    pub fn stateless() -> Self {
        Self {
            backend: None,
            max_backoff_ms: MAX_BACKOFF_TIMEOUT_FOR_MVCC_GET,
        }
    }

    #[cfg(test)]
    fn with_backend(backend: Arc<dyn MvccBackend>) -> Self {
        Self {
            backend: Some(backend),
            max_backoff_ms: MAX_BACKOFF_TIMEOUT_FOR_MVCC_GET,
        }
    }

    #[cfg(test)]
    fn with_backend_and_budget(backend: Arc<dyn MvccBackend>, max_backoff_ms: u64) -> Self {
        Self {
            backend: Some(backend),
            max_backoff_ms,
        }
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

    /// FindTableIndexOfRegion finds what table or index is involved in this hot region.
    // go: Helper.FindTableIndexOfRegion L2 (takes RegionFrameMatcher seam for D03.2 RegionFrameRange; InfoSchemaV2::schema_table_infos is async)
    pub async fn find_table_index_of_region<R: RegionFrameMatcher + ?Sized>(
        &self,
        is: &InfoSchemaV2,
        hot_range: &mut R,
    ) -> Option<FrameItem> {
        for db_info in is.all_schemas() {
            let tbl_infos = is
                .schema_table_infos(Ctx::background(), &db_info.name)
                .await
                .ok()
                .flatten()
                .unwrap_or_default();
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
            let table_infos = is
                .schema_table_infos(Ctx::background(), &db.name)
                .await
                .ok()
                .flatten()
                .unwrap_or_default();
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

/// Minimal PD HTTP region descriptor (`pd.RegionInfo`) for key-range intersection mapping.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PdRegionInfo {
    pub id: i64,
    pub start_key: String,
    pub end_key: String,
}

/// Minimal PD HTTP regions collection (`pd.RegionsInfo`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PdRegionsInfo {
    pub count: i64,
    pub regions: Vec<PdRegionInfo>,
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
    type ResolveResult = Result<u64, tikv_client::Error>;

    #[derive(Clone, Debug)]
    struct RecordedResolve {
        lock: kvrpcpb::LockInfo,
        caller_start_ts: u64,
        for_read: bool,
    }

    struct MockBackend {
        mvcc_responses: Mutex<VecDeque<MvccRespResult>>,
        low_res_ts: Mutex<VecDeque<Result<u64, tikv_client::Error>>>,
        resolve_results: Mutex<VecDeque<ResolveResult>>,
        seen_keys: Mutex<Vec<Vec<u8>>>,
        seen_resolves: Mutex<Vec<RecordedResolve>>,
        repeat_last_mvcc: bool,
    }

    impl MockBackend {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                mvcc_responses: Mutex::new(VecDeque::new()),
                low_res_ts: Mutex::new(VecDeque::new()),
                resolve_results: Mutex::new(VecDeque::new()),
                seen_keys: Mutex::new(Vec::new()),
                seen_resolves: Mutex::new(Vec::new()),
                repeat_last_mvcc: false,
            })
        }

        fn push_mvcc(&self, resp: MvccRespResult) {
            self.mvcc_responses.lock().push_back(resp);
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
            region_error: Some(errorpb::Error {
                not_leader: Some(errorpb::NotLeader::default()),
                ..Default::default()
            }),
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
                region_error: Some(errorpb::Error {
                    not_leader: Some(errorpb::NotLeader::default()),
                    ..Default::default()
                }),
                ..Default::default()
            })])),
            low_res_ts: Mutex::new(VecDeque::new()),
            resolve_results: Mutex::new(VecDeque::new()),
            seen_keys: Mutex::new(Vec::new()),
            seen_resolves: Mutex::new(Vec::new()),
            repeat_last_mvcc: true,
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
        };
        let r_unbounded_end = PdRegionInfo {
            id: 2,
            start_key: "20".to_owned(),
            end_key: String::new(),
        };
        let r_unbounded_both = PdRegionInfo {
            id: 3,
            start_key: String::new(),
            end_key: String::new(),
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
                },
                PdRegionInfo {
                    id: 20,
                    start_key: t1_range.get_start_key().to_owned(),
                    end_key: t1_range.get_end_key().to_owned(),
                },
                PdRegionInfo {
                    id: 30,
                    start_key: ranges[0].get_start_key().to_owned(),
                    end_key: String::new(),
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
}
