//! Control-plane TiKV backends for D06.4 part 2 cached tables (`specs/D06.4-table/cached-table-spec.md` §2.3):
//! - [`TikvTableCacheMetaStore`]: optimistic KV transactions over `mysql.table_cache_meta`
//!   (byte-compatible RowCodec v2 writes preserving `oldReadLease`, dynamic schema lookup via
//!   `InfoCache`, zero automatic commit retry).
//! - [`TikvTableSnapshotLoader`]: streaming control-plane table scan `[t{tid}, t{tid+1})` with
//!   cooperative yields (every 256 KVs), cancellation checks, and 256 MiB OOM guardrail.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_base::gostd::time::utc;
use tidb_infoschema::InfoCache;
use tidb_infoschema::table::{
    CachedTableLockType, ImmutableKvCache, ImmutableKvCacheBuilder, TableCacheMetaRow,
    TableCacheMetaStore, TableCacheMetaTxn, TableCacheRuntime, TableSnapshotLoader,
};
use tidb_kv::context::RequestSource;
use tidb_kv::key::{Handle, IntHandle};
use tidb_kv::kv::Storage;
use tidb_kv::option::{
    InternalTxnCacheTable, InternalTxnMeta, RequestSourceInternal, RequestSourceType, ScanBatchSize,
};
use tidb_model::{ColumnInfo, TableInfo};
use tidb_parser::model::CIStr;
use tidb_parser::types::FieldType;
use tidb_tablecodec::rowcodec::Encoder as RowEncoder;
use tidb_tablecodec::tablecodec as tc;
use tidb_types::datum::{
    Datum, KindInt64, KindMysqlEnum, KindUint64, new_int_datum, new_mysql_enum_datum,
};
use tidb_types::enum_type::Enum;
use tikv_client::{
    Backoff, CheckLevel, RetryOptions, TimestampExt, TransactionClient, TransactionOptions,
};
use tokio_util::sync::CancellationToken;

use crate::copr::tikv::get_request_source;
use crate::driver::TikvStore;
use crate::driver::txn::error::extract_key_err;

/// Batch size for streaming cached-table snapshots from TiKV (spec §3.2.2).
const CACHE_SCAN_BATCH_SIZE: isize = 1024;
/// Cooperative yield stride during snapshot loading on the 2-thread `ControlRuntime` (spec §3.2.2).
const CACHE_SCAN_YIELD_STRIDE: usize = 256;
/// Default backoff budget for control-plane `mysql.table_cache_meta` region/lock resolution (ms).
const META_BACKOFF_BUDGET_MS: u64 = 20_000;

/// Dynamically resolved table & column layout of `mysql.table_cache_meta`.
#[derive(Clone, Debug)]
pub struct MetaTableLayout {
    pub table_id: i64,
    pub lock_type_col: Arc<ColumnInfo>,
    pub lease_col: Arc<ColumnInfo>,
    pub old_read_lease_col: Arc<ColumnInfo>,
}

impl MetaTableLayout {
    /// Extracts column IDs and types from `mysql.table_cache_meta` [`TableInfo`] without
    /// hardcoding table or column IDs (`specs/D06.4-table/cached-table-spec.md` §2.3).
    // glue: dynamic schema resolution for mysql.table_cache_meta
    pub fn from_table_info(tbl: &TableInfo) -> Result<Self, Error> {
        let cols = tbl.columns.as_deref().unwrap_or(&[]);
        let find = |lower_name: &str| -> Result<Arc<ColumnInfo>, Error> {
            cols.iter()
                .find(|c| c.name.l == lower_name)
                .map(Arc::clone)
                .ok_or_else(|| {
                    tidb_base::errors::new(format!(
                        "mysql.table_cache_meta missing column `{lower_name}`"
                    ))
                })
        };
        Ok(Self {
            table_id: tbl.id,
            lock_type_col: find("lock_type")?,
            lease_col: find("lease")?,
            old_read_lease_col: find("oldreadlease")?,
        })
    }
}

/// Encodes the TiKV record key for `mysql.table_cache_meta` row `tid` (`PKIsHandle = true`).
// glue: tablecodec record key encoding for mysql.table_cache_meta
pub fn encode_meta_row_key(meta_table_id: i64, tid: i64) -> Vec<u8> {
    tc::encode_row_key_with_handle(meta_table_id, &Handle::Int(IntHandle(tid))).0
}

/// Encodes `(lock_type, lease, old_read_lease)` into a RowCodec v2 value byte-compatible with Go
/// TiDB's `UPDATE mysql.table_cache_meta` (`specs/D06.4-table/cached-table-spec.md` §2.3).
// glue: rowcodec v2 encoding for mysql.table_cache_meta
pub fn encode_meta_row_value(
    layout: &MetaTableLayout,
    lock_type: CachedTableLockType,
    lease: u64,
    old_read_lease: u64,
) -> Result<Vec<u8>, Error> {
    let col_ids = [
        layout.lock_type_col.id,
        layout.lease_col.id,
        layout.old_read_lease_col.id,
    ];
    let vals = [
        new_mysql_enum_datum(Enum {
            name: lock_type.as_str().as_bytes().to_vec(),
            value: lock_type.to_mysql_enum_value(),
        }),
        new_int_datum(lease as i64),
        new_int_datum(old_read_lease as i64),
    ];
    let mut enc = RowEncoder::with_enable(true);
    tc::encode_row(Some(&utc()), &vals, &col_ids, None, Some(&mut enc))
}

/// Decodes a RowCodec v1 or v2 `mysql.table_cache_meta` value into [`TableCacheMetaRow`].
// glue: rowcodec v1/v2 decoding for mysql.table_cache_meta
pub fn decode_meta_row_value(
    layout: &MetaTableLayout,
    val: &[u8],
) -> Result<TableCacheMetaRow, Error> {
    let mut col_types: HashMap<i64, &FieldType> = HashMap::with_capacity(3);
    col_types.insert(layout.lock_type_col.id, &layout.lock_type_col.field_type);
    col_types.insert(layout.lease_col.id, &layout.lease_col.field_type);
    col_types.insert(
        layout.old_read_lease_col.id,
        &layout.old_read_lease_col.field_type,
    );

    let row = tc::decode_row_to_datum_map(val, &col_types, Some(&utc()))?;

    let lock_type = match row.get(&layout.lock_type_col.id) {
        None => CachedTableLockType::None,
        Some(d) if d.is_null() => CachedTableLockType::None,
        Some(d) => match d.kind() {
            k if k == KindMysqlEnum => {
                CachedTableLockType::from_mysql_enum_value(d.get_mysql_enum().value)?
            }
            k if k == KindUint64 => CachedTableLockType::from_mysql_enum_value(d.get_uint64())?,
            k if k == KindInt64 => {
                CachedTableLockType::from_mysql_enum_value(d.get_int64() as u64)?
            }
            other => {
                return Err(tidb_base::errors::new(format!(
                    "unexpected datum kind {other} for mysql.table_cache_meta.lock_type"
                )));
            }
        },
    };

    let lease = decode_u64_datum(row.get(&layout.lease_col.id), "lease")?;
    let old_read_lease = decode_u64_datum(row.get(&layout.old_read_lease_col.id), "oldReadLease")?;

    Ok(TableCacheMetaRow {
        lock_type,
        lease,
        old_read_lease,
    })
}

// glue: extract BIGINT(20) column as u64 matching Go chunk.Row.GetUint64
fn decode_u64_datum(datum: Option<&Datum>, col_name: &str) -> Result<u64, Error> {
    let Some(d) = datum else {
        return Ok(0);
    };
    if d.is_null() {
        return Ok(0);
    }
    match d.kind() {
        k if k == KindInt64 => Ok(d.get_int64() as u64),
        k if k == KindUint64 => Ok(d.get_uint64()),
        other => Err(tidb_base::errors::new(format!(
            "unexpected datum kind {other} for mysql.table_cache_meta.{col_name}"
        ))),
    }
}

/// Async callback returning the latest `mysql.table_cache_meta` [`TableInfo`] from InfoSchema.
pub type MetaTableLookup =
    Arc<dyn Fn() -> futures::future::BoxFuture<'static, Option<Arc<TableInfo>>> + Send + Sync>;

/// Control-plane [`TableCacheMetaStore`] backed by `tikv_client::TransactionClient` (`ctrl_kv`).
pub struct TikvTableCacheMetaStore {
    client: Arc<TransactionClient>,
    meta_table_lookup: MetaTableLookup,
    retry_options: RetryOptions,
}

impl TikvTableCacheMetaStore {
    /// Creates a [`TikvTableCacheMetaStore`] using `client` (connected on `ControlRuntime`) and
    /// dynamic `mysql.table_cache_meta` lookup from `meta_table_lookup`.
    // glue: constructor for TikvTableCacheMetaStore
    pub fn new(client: Arc<TransactionClient>, meta_table_lookup: MetaTableLookup) -> Self {
        let budget = Backoff::time_budget(META_BACKOFF_BUDGET_MS);
        Self {
            client,
            meta_table_lookup,
            retry_options: RetryOptions::new(budget.clone(), budget),
        }
    }

    /// Creates a [`TikvTableCacheMetaStore`] resolving `mysql.table_cache_meta` from `info_cache`.
    // glue: constructor wired to InfoCache
    pub fn with_info_cache(client: Arc<TransactionClient>, info_cache: Arc<InfoCache>) -> Self {
        let lookup: MetaTableLookup = Arc::new(move || {
            let ic = Arc::clone(&info_cache);
            Box::pin(async move {
                let is = ic.get_latest()?;
                let (tbl, err) = is
                    .table_info_by_name(&CIStr::new("mysql"), &CIStr::new("table_cache_meta"))
                    .await;
                if err.is_ok() { tbl } else { None }
            })
        });
        Self::new(client, lookup)
    }

    // glue: resolve latest mysql.table_cache_meta schema
    async fn resolve_layout(&self) -> Result<MetaTableLayout, Error> {
        let tbl = (self.meta_table_lookup)().await.ok_or_else(|| {
            tidb_base::errors::new("mysql.table_cache_meta not found in InfoSchema")
        })?;
        MetaTableLayout::from_table_info(&tbl)
    }
}

struct TikvTableCacheMetaTxn {
    txn: tikv_client::Transaction,
    layout: MetaTableLayout,
    start_ts: u64,
    dirty: bool,
}

// glue: wire request_source matching Go kv.WithInternalSourceType(ctx, kv.InternalTxnMeta)
fn meta_wire_request_source() -> String {
    let src = RequestSource {
        request_source_internal: true,
        request_source_type: InternalTxnMeta.to_owned(),
        ..Default::default()
    };
    get_request_source(&src)
}

#[async_trait]
impl TableCacheMetaTxn for TikvTableCacheMetaTxn {
    fn start_ts(&self) -> u64 {
        self.start_ts
    }

    async fn load_meta_row(&mut self, tid: i64) -> Result<TableCacheMetaRow, Error> {
        let key = encode_meta_row_key(self.layout.table_id, tid);
        let raw = self
            .txn
            .get(key)
            .await
            .map_err(|e| extract_key_err(e.into()))?;
        let Some(val) = raw else {
            return Err(tidb_base::errors::new(format!(
                "table_cache_meta tid not exist {tid}"
            )));
        };
        decode_meta_row_value(&self.layout, &val)
    }

    async fn update_meta_row(
        &mut self,
        tid: i64,
        lock_type: CachedTableLockType,
        lease: u64,
        old_read_lease: u64,
    ) -> Result<(), Error> {
        let key = encode_meta_row_key(self.layout.table_id, tid);
        let val = encode_meta_row_value(&self.layout, lock_type, lease, old_read_lease)?;
        self.txn
            .put(key, val)
            .await
            .map_err(|e| extract_key_err(e.into()))?;
        self.dirty = true;
        Ok(())
    }

    async fn commit(mut self: Box<Self>) -> Result<(), Error> {
        if !self.dirty {
            return Ok(());
        }
        self.txn
            .commit()
            .await
            .map(|_| ())
            .map_err(|e| extract_key_err(e.into()))
    }

    async fn rollback(mut self: Box<Self>) -> Result<(), Error> {
        if !self.dirty {
            return Ok(());
        }
        self.txn
            .rollback()
            .await
            .map_err(|e| extract_key_err(e.into()))
    }
}

#[async_trait]
impl TableCacheMetaStore for TikvTableCacheMetaStore {
    async fn begin_optimistic(&self) -> Result<Box<dyn TableCacheMetaTxn>, Error> {
        let layout = self.resolve_layout().await?;
        let options = TransactionOptions::new_optimistic()
            .retry_options(self.retry_options.clone())
            .request_source(Some(meta_wire_request_source()))
            .drop_check(CheckLevel::None);
        let txn = self
            .client
            .begin_with_options(options)
            .await
            .map_err(|e| extract_key_err(e.into()))?;
        let start_ts = txn.start_timestamp().version();
        Ok(Box::new(TikvTableCacheMetaTxn {
            txn,
            layout,
            start_ts,
            dirty: false,
        }))
    }

    async fn load_meta_row(&self, tid: i64) -> Result<TableCacheMetaRow, Error> {
        let layout = self.resolve_layout().await?;
        let ts = self
            .client
            .current_timestamp()
            .await
            .map_err(|e| extract_key_err(e.into()))?;
        let options = TransactionOptions::new_optimistic()
            .read_only()
            .retry_options(self.retry_options.clone())
            .request_source(Some(meta_wire_request_source()));
        let mut snap = self.client.snapshot(ts, options);
        let key = encode_meta_row_key(layout.table_id, tid);
        let raw = snap.get(key).await.map_err(|e| extract_key_err(e.into()))?;
        let Some(val) = raw else {
            return Err(tidb_base::errors::new(format!(
                "table_cache_meta tid not exist {tid}"
            )));
        };
        decode_meta_row_value(&layout, &val)
    }
}

/// Control-plane [`TableSnapshotLoader`] streaming `[t{tid}, t{tid+1})` through a `kv::Storage`
/// (in production, the control-plane [`TikvStore`] built from `ctrl_kv`).
pub struct TikvTableSnapshotLoader {
    storage: Arc<dyn Storage>,
}

impl TikvTableSnapshotLoader {
    /// Creates a [`TikvTableSnapshotLoader`] backed by `storage`.
    // glue: constructor for TikvTableSnapshotLoader
    pub fn new(storage: Arc<dyn Storage>) -> Self {
        Self { storage }
    }
}

#[async_trait]
impl TableSnapshotLoader for TikvTableSnapshotLoader {
    async fn scan_table_kv(
        &self,
        table_id: i64,
        max_bytes: usize,
        cancel: &CancellationToken,
    ) -> Result<(ImmutableKvCache, u64), Error> {
        if cancel.is_cancelled() {
            return Err(tidb_base::errors::new(
                "cached table snapshot load cancelled",
            ));
        }
        let ver = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                return Err(tidb_base::errors::new("cached table snapshot load cancelled"));
            }
            res = self.storage.current_version("") => res?,
        };
        let start_ts = ver.ver;
        let snap = self.storage.get_snapshot(ver);
        snap.set_option(ScanBatchSize, Box::new(CACHE_SCAN_BATCH_SIZE));
        snap.set_option(RequestSourceInternal, Box::new(true));
        snap.set_option(
            RequestSourceType,
            Box::new(InternalTxnCacheTable.to_owned()),
        );

        let prefix = tc::gen_table_prefix(table_id);
        let end = prefix.prefix_next();
        let mut iter = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                return Err(tidb_base::errors::new("cached table snapshot load cancelled"));
            }
            res = snap.iter(&prefix, &end) => res?,
        };
        let mut builder = ImmutableKvCacheBuilder::new(max_bytes);
        let mut count: usize = 0;

        while iter.valid() && iter.key().has_prefix(&prefix) {
            if count.is_multiple_of(CACHE_SCAN_YIELD_STRIDE) {
                if cancel.is_cancelled() {
                    iter.close();
                    return Err(tidb_base::errors::new(
                        "cached table snapshot load cancelled",
                    ));
                }
                if count > 0 {
                    tokio::task::yield_now().await;
                }
            }
            if let Err(err) = builder.push(&iter.key().0, iter.value()) {
                iter.close();
                return Err(err);
            }
            count += 1;
            let next_res = tokio::select! {
                biased;
                _ = cancel.cancelled() => {
                    iter.close();
                    return Err(tidb_base::errors::new(
                        "cached table snapshot load cancelled",
                    ));
                }
                res = iter.next() => res,
            };
            if let Err(err) = next_res {
                iter.close();
                return Err(err);
            }
        }
        iter.close();
        if cancel.is_cancelled() {
            return Err(tidb_base::errors::new(
                "cached table snapshot load cancelled",
            ));
        }
        Ok((builder.finish(), start_ts))
    }
}

/// Builds a production [`TableCacheRuntime`] wired to the control-plane [`TikvStore`] (`ctrl_kv`),
/// `InfoCache`, `ControlRuntime` handle, and domain shutdown token.
// glue: production TableCacheRuntime constructor over control-plane TikvStore
pub fn new_tikv_table_cache_runtime(
    ctrl_store: Arc<TikvStore>,
    info_cache: Arc<InfoCache>,
    ctrl_handle: tokio::runtime::Handle,
    shutdown: CancellationToken,
) -> Arc<TableCacheRuntime> {
    let meta_store: Arc<dyn TableCacheMetaStore> = Arc::new(
        TikvTableCacheMetaStore::with_info_cache(Arc::clone(ctrl_store.client()), info_cache),
    );
    let loader: Arc<dyn TableSnapshotLoader> =
        Arc::new(TikvTableSnapshotLoader::new(ctrl_store as Arc<dyn Storage>));
    Arc::new(TableCacheRuntime::new(
        meta_store,
        loader,
        ctrl_handle,
        shutdown,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::mysql;
    use tidb_kv::kv::{
        BatchGetOption, BatchGetter, Client, ClientSendOption, GetOption, Getter,
        Iterator as KvIterator, KvFuture, OptionValue, Request, Response, Retriever, Snapshot,
        Storage, Transaction, TxnOption, ValueEntry,
    };
    use tidb_kv::version::{Version, new_version};
    use tidb_kv::{Context, Key};
    use tidb_model::{StatePublic, TableInfo};

    fn make_meta_table_info(table_id: i64, col_ids: [i64; 4]) -> TableInfo {
        let mut tid_ft = FieldType::default();
        tid_ft.set_type(mysql::TypeLonglong);

        let mut lock_ft = FieldType::default();
        lock_ft.set_type(mysql::TypeEnum);
        lock_ft.set_elems(Some(vec![
            b"NONE".to_vec(),
            b"READ".to_vec(),
            b"INTEND".to_vec(),
            b"WRITE".to_vec(),
        ]));

        let mut lease_ft = FieldType::default();
        lease_ft.set_type(mysql::TypeLonglong);

        let mut old_ft = FieldType::default();
        old_ft.set_type(mysql::TypeLonglong);

        let make_col = |id, name: &str, offset, ft| {
            Arc::new(ColumnInfo {
                id,
                name: CIStr::new(name),
                offset,
                field_type: ft,
                state: StatePublic,
                ..Default::default()
            })
        };

        TableInfo {
            id: table_id,
            name: CIStr::new("table_cache_meta"),
            pk_is_handle: true,
            columns: Some(vec![
                make_col(col_ids[0], "tid", 0, tid_ft),
                make_col(col_ids[1], "lock_type", 1, lock_ft),
                make_col(col_ids[2], "lease", 2, lease_ft),
                make_col(col_ids[3], "oldReadLease", 3, old_ft),
            ]),
            state: StatePublic,
            ..Default::default()
        }
    }

    #[test]
    fn meta_row_key_and_rowcodec_v2_v1_round_trip_with_dynamic_col_ids() {
        // Use non-default table/column IDs to prove nothing is hardcoded.
        let tbl = make_meta_table_info(77, [10, 20, 30, 40]);
        let layout = MetaTableLayout::from_table_info(&tbl).unwrap();
        assert_eq!(layout.table_id, 77);
        assert_eq!(layout.lock_type_col.id, 20);
        assert_eq!(layout.lease_col.id, 30);
        assert_eq!(layout.old_read_lease_col.id, 40);

        let key = encode_meta_row_key(layout.table_id, 12345);
        assert_eq!(
            key,
            tc::encode_row_key_with_handle(77, &Handle::Int(IntHandle(12345))).0
        );

        let large_lease = 1_766_000_000_000u64 << 18;
        let old_lease = 1_765_999_990_000u64 << 18;

        for lt in [
            CachedTableLockType::None,
            CachedTableLockType::Read,
            CachedTableLockType::Intend,
            CachedTableLockType::Write,
        ] {
            // RowCodec v2 round-trip.
            let encoded_v2 = encode_meta_row_value(&layout, lt, large_lease, old_lease).unwrap();
            assert_eq!(encoded_v2[0], 0x80, "must emit RowCodec v2 magic byte");
            let decoded = decode_meta_row_value(&layout, &encoded_v2).unwrap();
            assert_eq!(decoded.lock_type, lt);
            assert_eq!(decoded.lease, large_lease);
            assert_eq!(decoded.old_read_lease, old_lease);

            // RowCodec v1 compatibility (e.g., rows written by Go internal session).
            let col_ids = [20, 30, 40];
            let vals = [
                new_mysql_enum_datum(Enum {
                    name: lt.as_str().as_bytes().to_vec(),
                    value: lt.to_mysql_enum_value(),
                }),
                new_int_datum(large_lease as i64),
                new_int_datum(old_lease as i64),
            ];
            let encoded_v1 = tc::encode_row(Some(&utc()), &vals, &col_ids, None, None).unwrap();
            let decoded_v1 = decode_meta_row_value(&layout, &encoded_v1).unwrap();
            assert_eq!(decoded_v1, decoded);
        }

        // Missing column fails cleanly.
        let mut bad = tbl;
        bad.columns.as_mut().unwrap().pop();
        assert!(MetaTableLayout::from_table_info(&bad).is_err());
    }

    struct MemStorage {
        ver: u64,
        entries: Vec<(Key, Vec<u8>)>,
    }

    struct MemSnap {
        entries: Vec<(Key, Vec<u8>)>,
    }

    struct MemIter {
        entries: Vec<(Key, Vec<u8>)>,
        pos: usize,
    }

    impl KvIterator for MemIter {
        fn valid(&self) -> bool {
            self.pos < self.entries.len()
        }
        fn key(&self) -> &Key {
            static EMPTY: Key = Key(Vec::new());
            self.entries.get(self.pos).map_or(&EMPTY, |(k, _)| k)
        }
        fn value(&self) -> &[u8] {
            self.entries
                .get(self.pos)
                .map_or(&[], |(_, v)| v.as_slice())
        }
        fn next(&mut self) -> KvFuture<'_, ()> {
            self.pos += 1;
            Box::pin(async { Ok(()) })
        }
        fn close(&mut self) {}
    }

    impl Getter for MemSnap {
        fn get<'a>(
            &'a self,
            _ctx: &'a Context,
            _k: &'a Key,
            _opts: &'a [GetOption],
        ) -> KvFuture<'a, ValueEntry> {
            Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
        }
    }

    impl Retriever for MemSnap {
        fn iter<'a: 'f, 'f>(
            &'a self,
            k: &'f Key,
            upper_bound: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            let entries: Vec<_> = self
                .entries
                .iter()
                .filter(|(ek, _)| {
                    ek.0.as_slice() >= k.0.as_slice()
                        && (upper_bound.0.is_empty() || ek.0.as_slice() < upper_bound.0.as_slice())
                })
                .cloned()
                .collect();
            Box::pin(async move {
                let it: Box<dyn KvIterator + 'a> = Box::new(MemIter { entries, pos: 0 });
                Ok(it)
            })
        }
        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            _k: &'f Key,
            _lower_bound: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            Box::pin(async {
                let it: Box<dyn KvIterator + 'a> = Box::new(MemIter {
                    entries: Vec::new(),
                    pos: 0,
                });
                Ok(it)
            })
        }
    }

    impl BatchGetter for MemSnap {
        fn batch_get<'a>(
            &'a self,
            _ctx: &'a Context,
            _keys: &'a [Key],
            _opts: &'a [BatchGetOption],
        ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
            Box::pin(async { Ok(HashMap::new()) })
        }
    }

    impl Snapshot for MemSnap {
        fn set_option(&self, _opt: isize, _val: OptionValue) {}
    }

    struct DummyClient;
    impl Client for DummyClient {
        fn send(
            &self,
            _ctx: &Context,
            _req: &Request,
            _vars: Option<Box<dyn std::any::Any + Send + Sync>>,
            _opt: &ClientSendOption,
        ) -> Box<dyn Response> {
            unimplemented!()
        }
        fn is_request_type_supported(&self, _req_type: i64, _sub_type: i64) -> bool {
            false
        }
    }

    impl Storage for MemStorage {
        fn begin<'a>(&'a self, _opts: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            Box::pin(async { Err(tidb_base::errors::new("unused")) })
        }
        fn get_snapshot(&self, _ver: Version) -> Arc<dyn Snapshot> {
            Arc::new(MemSnap {
                entries: self.entries.clone(),
            })
        }
        fn get_client(&self) -> Arc<dyn Client> {
            Arc::new(DummyClient)
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "mem".to_owned()
        }
        fn current_version<'a>(&'a self, _txn_scope: &'a str) -> KvFuture<'a, Version> {
            let v = self.ver;
            Box::pin(async move { Ok(new_version(v)) })
        }
        fn name(&self) -> String {
            "mem".to_owned()
        }
        fn describe(&self) -> String {
            "mem".to_owned()
        }
        fn get_min_safe_ts(&self, _txn_scope: &str) -> u64 {
            0
        }
    }

    #[tokio::test]
    async fn snapshot_loader_streams_table_prefix_respects_cancel_and_guardrail() {
        let tid = 42i64;
        let mut entries = Vec::new();
        for i in 1..=600i64 {
            let k = tc::encode_row_key_with_handle(tid, &Handle::Int(IntHandle(i)));
            entries.push((k, format!("row-{i}").into_bytes()));
        }
        // Entry from adjacent table tid+1 MUST NOT be included.
        entries.push((
            tc::encode_row_key_with_handle(tid + 1, &Handle::Int(IntHandle(1))),
            b"other-table".to_vec(),
        ));
        entries.sort_by(|a, b| a.0.0.cmp(&b.0.0));

        let storage: Arc<dyn Storage> = Arc::new(MemStorage {
            ver: 999 << 18,
            entries,
        });
        let loader = TikvTableSnapshotLoader::new(storage);
        let cancel = CancellationToken::new();

        // Full scan returns all 600 rows of tid=42 and excludes tid=43.
        let (cache, start_ts) = loader
            .scan_table_kv(tid, 1024 * 1024, &cancel)
            .await
            .unwrap();
        assert_eq!(start_ts, 999 << 18);
        assert_eq!(cache.len(), 600);
        let k1 = tc::encode_row_key_with_handle(tid, &Handle::Int(IntHandle(1)));
        assert_eq!(cache.get(&k1.0), Some(b"row-1".as_slice()));

        // Guardrail aborts cleanly when max_bytes is exceeded.
        let err = loader.scan_table_kv(tid, 256, &cancel).await.unwrap_err();
        assert!(err.to_string().contains("safety limit"), "err={err}");

        // Cancelled token aborts immediately.
        cancel.cancel();
        let err = loader
            .scan_table_kv(tid, 1024 * 1024, &cancel)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("cancelled"), "err={err}");
    }

    #[test]
    fn extract_key_err_preserves_retryable_write_conflict_for_renew_lease() {
        use tikv_client::proto::kvrpcpb;
        let conflict = kvrpcpb::KeyError {
            conflict: Some(kvrpcpb::WriteConflict {
                start_ts: 100,
                conflict_ts: 200,
                key: b"t_meta".to_vec(),
                primary: b"t_meta".to_vec(),
                conflict_commit_ts: 201,
                ..Default::default()
            }),
            ..Default::default()
        };
        let err = extract_key_err(tikv_client::Error::KeyError(Box::new(conflict)).into());
        assert!(
            tidb_kv::error::is_txn_retryable_error(Some(&err)),
            "WriteConflict from mysql.table_cache_meta commit must be classified retryable: {err}"
        );

        let retryable = kvrpcpb::KeyError {
            retryable: "txn lock not found".to_owned(),
            ..Default::default()
        };
        let err = extract_key_err(tikv_client::Error::KeyError(Box::new(retryable)).into());
        assert!(
            tidb_kv::error::is_txn_retryable_error(Some(&err)),
            "Retryable key error must be classified retryable: {err}"
        );
    }

    /// Pinned Go TiDB v8.5.8 `tablecodec.EncodeRow` (RowCodec v2, `rowcodec.Encoder{Enable: true}`)
    /// golden wire bytes for `mysql.table_cache_meta` (`col_ids = [2, 3, 4]` for `lock_type`,
    /// `lease`, `oldReadLease`; verified byte-for-byte against Go v8.5.8 in #1309 review).
    #[test]
    fn meta_row_v2_matches_pinned_go_v858_golden_bytes() {
        let tbl = make_meta_table_info(45, [1, 2, 3, 4]);
        let layout = MetaTableLayout::from_table_info(&tbl).unwrap();
        let lease: u64 = 1_766_000_000_000u64 << 18; // 0x066c_b735_f000_0000
        let old_lease: u64 = 1_765_999_990_000u64 << 18; // 0x066c_b735_53c0_0000

        // RowCodec v2 layout (verified byte-for-byte against Go TiDB v8.5.8 tablecodec.EncodeRow):
        // [0x80 (ver), 0x00 (flags), 0x03,0x00 (3 not-null), 0x00,0x00 (0 null),
        //  0x02,0x03,0x04 (col_ids),
        //  0x01,0x00 (end of col2), 0x09,0x00 (end of col3), 0x11,0x00 (end of col4),
        //  enum_val (1B), lease (8B LE), oldReadLease (8B LE)]
        let cases: &[(CachedTableLockType, u64, u64, &[u8])] = &[
            (
                CachedTableLockType::None,
                0,
                0,
                &[
                    0x80, 0x00, 0x03, 0x00, 0x00, 0x00, 0x02, 0x03, 0x04, 0x01, 0x00, 0x02, 0x00,
                    0x03, 0x00, 0x01, 0x00, 0x00,
                ],
            ),
            (
                CachedTableLockType::Read,
                lease,
                old_lease,
                &[
                    0x80, 0x00, 0x03, 0x00, 0x00, 0x00, 0x02, 0x03, 0x04, 0x01, 0x00, 0x09, 0x00,
                    0x11, 0x00, 0x02, 0x00, 0x00, 0x00, 0xf0, 0x35, 0xb7, 0x6c, 0x06, 0x00, 0x00,
                    0xc0, 0x53, 0x35, 0xb7, 0x6c, 0x06,
                ],
            ),
            (
                CachedTableLockType::Intend,
                lease,
                old_lease,
                &[
                    0x80, 0x00, 0x03, 0x00, 0x00, 0x00, 0x02, 0x03, 0x04, 0x01, 0x00, 0x09, 0x00,
                    0x11, 0x00, 0x03, 0x00, 0x00, 0x00, 0xf0, 0x35, 0xb7, 0x6c, 0x06, 0x00, 0x00,
                    0xc0, 0x53, 0x35, 0xb7, 0x6c, 0x06,
                ],
            ),
            (
                CachedTableLockType::Write,
                lease,
                0,
                &[
                    0x80, 0x00, 0x03, 0x00, 0x00, 0x00, 0x02, 0x03, 0x04, 0x01, 0x00, 0x09, 0x00,
                    0x0a, 0x00, 0x04, 0x00, 0x00, 0x00, 0xf0, 0x35, 0xb7, 0x6c, 0x06, 0x00,
                ],
            ),
        ];

        for &(lt, l, ol, golden) in cases {
            let encoded = encode_meta_row_value(&layout, lt, l, ol).unwrap();
            assert_eq!(encoded.as_slice(), golden, "golden mismatch for {lt:?}");
            let decoded = decode_meta_row_value(&layout, golden).unwrap();
            assert_eq!(
                decoded,
                TableCacheMetaRow {
                    lock_type: lt,
                    lease: l,
                    old_read_lease: ol,
                }
            );
        }
    }
}
