//! Control-plane TiKV backend for `mysql.bind_info` pessimistic writes (`D13.2` Slice 4a,
//! Decision 1B, `specs/D13.2-sql-binding/spec.md` §1.4).
//!
//! Defines [`BindInfoTxnError`], [`BindInfoWriteTxn`], [`BindInfoStore`] and implements
//! [`TikvBindInfoStore`] directly over `Arc<tikv_client::TransactionClient>` (following the
//! [`crate::cached_table::TikvTableCacheMetaStore`] pattern and leaving `TikvTxn` read-only)
//! with 100% async I/O (zero `block_on`):
//! - TiKV pessimistic transactions (`begin_with_options(TransactionOptions::new_pessimistic())`)
//!   with `InternalTxnBindInfo` wire request source.
//! - Post-lock fresh PD TSO (`current_timestamp()`) current-read snapshots (`ts_r > commit_ts`).
//! - Pre-commit `TableInfo` JSON schema-change verification at a fresh TSO.
//! - Shared `tidb-systable::autoid::RowIdAllocator` meta allocation over `m/DB:<db_id>/TID:<tid>`
//!   so `_tidb_rowid` ranges never overlap Go TiDB instances.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use tidb_base::Error;
use tidb_codec::{encode_bytes, encode_uint};
use tidb_infoschema::meta::{db_key_of, table_key_of};
use tidb_kv::context::RequestSource;
use tidb_kv::option::InternalTxnBindInfo;
use tidb_systable::autoid::{IdAccessor, RowIdAllocator};
use tikv_client::metrics::BackoffType;
use tikv_client::{
    Backoff, CheckLevel, RetryOptions, Timestamp, TransactionClient, TransactionOptions,
};

use crate::copr::tikv::get_request_source;

/// Default backoff budget for control-plane `mysql.bind_info` region/lock resolution (ms).
const BIND_INFO_BACKOFF_BUDGET_MS: u64 = 20_000;
/// Batch size for paginated current-read snapshot scans.
const BIND_INFO_SCAN_BATCH_SIZE: u32 = 1024;
/// Retry limit for optimistic meta row-ID counter transactions (`kv.RunInNewTxn` default 100).
const META_TXN_RETRIES: usize = 100;
/// Meta hash-data key type tag (`structure.HashData = 'h'`, matching `TxStructure.encodeHashDataKey`).
const META_HASH_DATA_FLAG: u64 = b'h' as u64;

/// Error classification returned by [`BindInfoStore`] / [`BindInfoWriteTxn`].
#[derive(Debug)]
pub enum BindInfoTxnError {
    /// Retryable conflict or schema change: caller rolls back and retries the whole txn.
    Retryable(Error),
    /// TiKV pessimistic lock wait timeout: caller rolls back and surfaces error immediately.
    LockWaitTimeout(Error),
    /// Non-retryable storage or invariant error: caller rolls back and surfaces error immediately.
    Fatal(Error),
}

impl BindInfoTxnError {
    // glue: unwrap inner tidb_base::Error
    pub fn into_error(self) -> Error {
        match self {
            Self::Retryable(e) | Self::LockWaitTimeout(e) | Self::Fatal(e) => e,
        }
    }
}

/// One control-plane pessimistic transaction against `mysql.bind_info`.
///
/// Implemented in production by [`TikvBindInfoStore`] over `Arc<tikv_client::TransactionClient>`
/// (leaving `TikvTxn` read-only) and by in-process mock stores in unit/integration tests.
#[async_trait]
pub trait BindInfoWriteTxn: Send {
    /// Acquires TiKV pessimistic row locks on `keys`, advancing the transaction's `for_update_ts`.
    async fn lock_keys(&mut self, keys: Vec<Vec<u8>>) -> Result<(), BindInfoTxnError>;

    /// Acquires a fresh PD TSO `ts_r` AFTER [`Self::lock_keys`] succeeds so all subsequent
    /// [`Self::current_read_scan`] and [`Self::current_read_get`] calls observe a consistent
    /// post-lock snapshot `ts_r > commit_ts(prior_lock_holder)` (even under Async Commit / 1PC).
    async fn refresh_current_read_ts(&mut self) -> Result<(), BindInfoTxnError>;

    /// Scans `[start, end)` at the latest current-read snapshot (`ts_r`).
    async fn current_read_scan(
        &mut self,
        start: Vec<u8>,
        end: Vec<u8>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, BindInfoTxnError>;

    /// Point-reads `key` at the latest current-read snapshot (`ts_r`).
    async fn current_read_get(&mut self, key: Vec<u8>)
    -> Result<Option<Vec<u8>>, BindInfoTxnError>;

    /// Buffers a `PUT` mutation in the pessimistic transaction.
    async fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), BindInfoTxnError>;

    /// Buffers an `INSERT` (`presume_not_exists`) mutation in the pessimistic transaction.
    async fn insert(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), BindInfoTxnError>;

    /// Buffers a `DELETE` mutation in the pessimistic transaction.
    async fn delete(&mut self, key: Vec<u8>) -> Result<(), BindInfoTxnError>;

    /// Verifies right before commit that `mysql.bind_info`'s meta `TableInfo` JSON at a fresh TSO
    /// still matches `expected_json`, returning `Err(BindInfoTxnError::Retryable(_))` on mismatch.
    async fn verify_table_info_unchanged(
        &mut self,
        db_id: i64,
        table_id: i64,
        expected_json: &[u8],
    ) -> Result<(), BindInfoTxnError>;

    /// Commits the pessimistic transaction (rolling back determinate failures and releasing locks).
    async fn commit(self: Box<Self>) -> Result<(), BindInfoTxnError>;

    /// Explicitly rolls back the pessimistic transaction and releases all locks.
    async fn rollback(self: Box<Self>);
}

/// Control-plane storage backend for `mysql.bind_info` pessimistic writes and `_tidb_rowid`
/// meta allocation (`specs/D13.2-sql-binding/spec.md` §1.4.2).
#[async_trait]
pub trait BindInfoStore: Send + Sync {
    /// Loads the raw meta `TableInfo` JSON for `mysql.bind_info` (returns `Ok(None)` in unit-test
    /// mocks that do not store meta JSON in KV).
    async fn load_table_info_raw(
        &self,
        db_id: i64,
        table_id: i64,
    ) -> Result<Option<Vec<u8>>, Error>;

    /// Starts a new TiKV pessimistic transaction (`TransactionOptions::new_pessimistic()`).
    async fn begin_pessimistic(&self) -> Result<Box<dyn BindInfoWriteTxn>, BindInfoTxnError>;

    /// Allocates `count` consecutive signed `_tidb_rowid` values `(min, max]` via
    /// `tidb-systable::autoid::RowIdAllocator` over the shared `m/DB:<db_id>/TID:<table_id>`
    /// meta counter (never overlapping Go TiDB allocations).
    async fn alloc_row_ids(
        &self,
        db_id: i64,
        table_id: i64,
        count: u64,
        auto_id_cache: i64,
        table_version: u16,
    ) -> Result<(i64, i64), Error>;
}

// glue: encode TiDB meta hash-data key matching `TxStructure.encodeHashDataKey` with prefix `m`
pub fn encode_meta_hash_data_key(key: &[u8], field: &[u8]) -> Vec<u8> {
    let mut ek = Vec::with_capacity(1 + key.len() + field.len() + 24);
    ek.push(b'm');
    encode_bytes(&mut ek, key);
    encode_uint(&mut ek, META_HASH_DATA_FLAG);
    encode_bytes(&mut ek, field);
    ek
}

// glue: wire request_source matching Go kv.WithInternalSourceType(ctx, kv.InternalTxnBindInfo)
fn bind_info_wire_request_source() -> String {
    let src = RequestSource {
        request_source_internal: true,
        request_source_type: InternalTxnBindInfo.to_owned(),
        ..Default::default()
    };
    get_request_source(&src)
}

// glue: detect TiKV write-conflict error for optimistic meta counter retries
fn is_write_conflict(err: &tikv_client::Error) -> bool {
    match err {
        tikv_client::Error::KeyError(k) => k.conflict.is_some(),
        tikv_client::Error::MultipleKeyErrors(list) => list.iter().any(is_write_conflict),
        tikv_client::Error::PessimisticLockError { inner, .. } => is_write_conflict(inner),
        _ => false,
    }
}

// glue: classify tikv_client::Error into BindInfoTxnError
fn classify_tikv_err(err: tikv_client::Error) -> BindInfoTxnError {
    fn classify_ref(e: &tikv_client::Error) -> u8 {
        // 0 = Fatal, 1 = Retryable, 2 = LockWaitTimeout
        match e {
            tikv_client::Error::PessimisticLockError { inner, .. } => classify_ref(inner),
            tikv_client::Error::MultipleKeyErrors(list) => {
                list.iter().map(classify_ref).max().unwrap_or(0)
            }
            tikv_client::Error::KeyError(k) => {
                if k.locked.is_some() {
                    2
                } else if k.conflict.is_some()
                    || !k.retryable.is_empty()
                    || k.deadlock.is_some()
                    || k.commit_ts_expired.is_some()
                    || k.txn_lock_not_found.is_some()
                {
                    1
                } else {
                    0
                }
            }
            tikv_client::Error::ResolveLockError(_) => 2,
            tikv_client::Error::BackoffExhausted {
                kind: BackoffType::TikvLockFast,
                ..
            } => 2,
            _ => 0,
        }
    }

    let class = classify_ref(&err);
    match class {
        2 => BindInfoTxnError::LockWaitTimeout(crate::driver::error::ErrLockWaitTimeout.clone()),
        1 => BindInfoTxnError::Retryable(tidb_base::errors::new(err.to_string())),
        _ => BindInfoTxnError::Fatal(tidb_base::errors::new(err.to_string())),
    }
}

/// Control-plane [`BindInfoStore`] backed by `Arc<tikv_client::TransactionClient>`.
pub struct TikvBindInfoStore {
    client: Arc<TransactionClient>,
    retry_options: RetryOptions,
    allocators: tokio::sync::Mutex<HashMap<i64, RowIdAllocator>>,
}

impl TikvBindInfoStore {
    /// Creates a [`TikvBindInfoStore`] over `client` (the control-plane TiKV client).
    // glue: constructor for TikvBindInfoStore
    pub fn new(client: Arc<TransactionClient>) -> Self {
        let budget = Backoff::time_budget(BIND_INFO_BACKOFF_BUDGET_MS);
        Self {
            client,
            retry_options: RetryOptions::new(budget.clone(), budget),
            allocators: tokio::sync::Mutex::new(HashMap::new()),
        }
    }

    // glue: read-only snapshot options with InternalTxnBindInfo request source
    fn snapshot_options(&self) -> TransactionOptions {
        TransactionOptions::new_optimistic()
            .read_only()
            .retry_options(self.retry_options.clone())
            .request_source(Some(bind_info_wire_request_source()))
    }

    // glue: optimistic meta txn options for RowIdAllocator refills
    fn meta_txn_options(&self) -> TransactionOptions {
        TransactionOptions::new_optimistic()
            .retry_options(self.retry_options.clone())
            .request_source(Some(bind_info_wire_request_source()))
            .drop_check(CheckLevel::None)
    }
}

struct TikvBindInfoWriteTxn {
    client: Arc<TransactionClient>,
    txn: tikv_client::Transaction,
    retry_options: RetryOptions,
    read_ts: Timestamp,
    dirty: bool,
}

impl TikvBindInfoWriteTxn {
    // glue: snapshot options for current_read_scan / current_read_get
    fn snapshot_options(&self) -> TransactionOptions {
        TransactionOptions::new_optimistic()
            .read_only()
            .retry_options(self.retry_options.clone())
            .request_source(Some(bind_info_wire_request_source()))
    }
}

#[async_trait]
impl BindInfoWriteTxn for TikvBindInfoWriteTxn {
    async fn lock_keys(&mut self, keys: Vec<Vec<u8>>) -> Result<(), BindInfoTxnError> {
        if keys.is_empty() {
            return Ok(());
        }
        self.txn.lock_keys(keys).await.map_err(classify_tikv_err)
    }

    async fn refresh_current_read_ts(&mut self) -> Result<(), BindInfoTxnError> {
        self.read_ts = self
            .client
            .current_timestamp()
            .await
            .map_err(classify_tikv_err)?;
        Ok(())
    }

    async fn current_read_scan(
        &mut self,
        start: Vec<u8>,
        end: Vec<u8>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, BindInfoTxnError> {
        let mut out = Vec::new();
        let mut cursor = start;
        while cursor < end {
            let mut snap = self
                .client
                .snapshot(self.read_ts.clone(), self.snapshot_options());
            let batch: Vec<_> = snap
                .scan(cursor.clone()..end.clone(), BIND_INFO_SCAN_BATCH_SIZE)
                .await
                .map_err(classify_tikv_err)?
                .collect();
            let count = batch.len();
            if let Some(last) = batch.last() {
                let mut next = Vec::from(last.0.clone());
                next.push(0);
                cursor = next;
            }
            for pair in batch {
                out.push((Vec::from(pair.0), pair.1));
            }
            if (count as u32) < BIND_INFO_SCAN_BATCH_SIZE {
                break;
            }
        }
        Ok(out)
    }

    async fn current_read_get(
        &mut self,
        key: Vec<u8>,
    ) -> Result<Option<Vec<u8>>, BindInfoTxnError> {
        let mut snap = self
            .client
            .snapshot(self.read_ts.clone(), self.snapshot_options());
        snap.get(key).await.map_err(classify_tikv_err)
    }

    async fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), BindInfoTxnError> {
        self.txn.put(key, value).await.map_err(classify_tikv_err)?;
        self.dirty = true;
        Ok(())
    }

    async fn insert(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), BindInfoTxnError> {
        self.txn
            .insert(key, value)
            .await
            .map_err(classify_tikv_err)?;
        self.dirty = true;
        Ok(())
    }

    async fn delete(&mut self, key: Vec<u8>) -> Result<(), BindInfoTxnError> {
        self.txn.delete(key).await.map_err(classify_tikv_err)?;
        self.dirty = true;
        Ok(())
    }

    async fn verify_table_info_unchanged(
        &mut self,
        db_id: i64,
        table_id: i64,
        expected_json: &[u8],
    ) -> Result<(), BindInfoTxnError> {
        let ts = self
            .client
            .current_timestamp()
            .await
            .map_err(classify_tikv_err)?;
        let mut snap = self.client.snapshot(ts, self.snapshot_options());
        let key = encode_meta_hash_data_key(&db_key_of(db_id), &table_key_of(table_id));
        let now = snap.get(key).await.map_err(classify_tikv_err)?;
        if now.as_deref() != Some(expected_json) {
            return Err(BindInfoTxnError::Retryable(tidb_base::errors::new(
                "mysql.bind_info TableInfo changed during binding write transaction",
            )));
        }
        Ok(())
    }

    async fn commit(mut self: Box<Self>) -> Result<(), BindInfoTxnError> {
        if !self.dirty {
            // Release any pessimistic locks (such as LockBindInfoSQL) without writing an MVCC
            // Lock record when the transaction produced no data mutations.
            let _ = self.txn.rollback().await;
            return Ok(());
        }
        match self.txn.commit().await {
            Ok(_) => Ok(()),
            Err(e) => {
                // `Committer::commit` intentionally skips rollback on `UndeterminedError`
                // (commit outcome may still succeed); only roll back determinate failures.
                if !matches!(e, tikv_client::Error::UndeterminedError(_)) {
                    let _ = self.txn.rollback().await;
                }
                Err(classify_tikv_err(e))
            }
        }
    }

    async fn rollback(mut self: Box<Self>) {
        let _ = self.txn.rollback().await;
    }
}

#[async_trait]
impl BindInfoStore for TikvBindInfoStore {
    async fn load_table_info_raw(
        &self,
        db_id: i64,
        table_id: i64,
    ) -> Result<Option<Vec<u8>>, Error> {
        let ts = self
            .client
            .current_timestamp()
            .await
            .map_err(|e| tidb_base::errors::new(e.to_string()))?;
        let mut snap = self.client.snapshot(ts, self.snapshot_options());
        let key = encode_meta_hash_data_key(&db_key_of(db_id), &table_key_of(table_id));
        snap.get(key)
            .await
            .map_err(|e| tidb_base::errors::new(e.to_string()))
    }

    async fn begin_pessimistic(&self) -> Result<Box<dyn BindInfoWriteTxn>, BindInfoTxnError> {
        let options = TransactionOptions::new_pessimistic()
            .retry_options(self.retry_options.clone())
            .request_source(Some(bind_info_wire_request_source()))
            .drop_check(CheckLevel::None);
        let txn = self
            .client
            .begin_with_options(options)
            .await
            .map_err(classify_tikv_err)?;
        let read_ts = self
            .client
            .current_timestamp()
            .await
            .map_err(classify_tikv_err)?;
        Ok(Box::new(TikvBindInfoWriteTxn {
            client: Arc::clone(&self.client),
            txn,
            retry_options: self.retry_options.clone(),
            read_ts,
            dirty: false,
        }))
    }

    async fn alloc_row_ids(
        &self,
        db_id: i64,
        table_id: i64,
        count: u64,
        auto_id_cache: i64,
        table_version: u16,
    ) -> Result<(i64, i64), Error> {
        if count == 0 {
            return Ok((0, 0));
        }
        let mut allocators = self.allocators.lock().await;
        let alloc = allocators.entry(table_id).or_insert_with(|| {
            RowIdAllocator::new(table_id, auto_id_cache, table_version, Instant::now())
                .with_db_id(db_id)
        });

        // Fast path: cached [base, end] range already satisfies `count` without any meta txn.
        if let Ok(n_i64) = i64::try_from(count)
            && alloc
                .base
                .checked_add(n_i64)
                .is_some_and(|next| next <= alloc.end)
        {
            let mut unreachable_txn =
                |_f: &mut dyn FnMut(&mut dyn IdAccessor) -> Result<(), Error>| {
                    Err(tidb_base::errors::new(
                        "unexpected meta refill on fast-path RowIdAllocator::alloc",
                    ))
                };
            return alloc.alloc(count, 1, 1, Instant::now(), &mut unreachable_txn);
        }

        // Refill path: run an async optimistic meta transaction on `m/DB:<db_id>/TID:<table_id>`
        // (matching Go v8.5.8 `meta.AutoIDAccessor.Inc` -> `TxStructure.HInc` -> `updateHash` at
        // `pkg/structure/hash.go:63-117`, which writes only the hash data key and does not maintain
        // a separate hash meta count key; zero `block_on` calls).
        let meta_key =
            encode_meta_hash_data_key(&db_key_of(db_id), format!("TID:{table_id}").as_bytes());
        let mut last_err: Option<tikv_client::Error> = None;
        for _ in 0..META_TXN_RETRIES {
            let mut txn = self
                .client
                .begin_with_options(self.meta_txn_options())
                .await
                .map_err(|e| tidb_base::errors::new(e.to_string()))?;
            let old = txn
                .get(meta_key.clone())
                .await
                .map_err(|e| tidb_base::errors::new(e.to_string()))?;
            let mut val: i64 = match &old {
                Some(v) => match std::str::from_utf8(v).ok().and_then(|s| s.parse().ok()) {
                    Some(n) => n,
                    None => {
                        let _ = txn.rollback().await;
                        return Err(tidb_base::errors::new("bad row-ID counter"));
                    }
                },
                None => 0,
            };

            // Compute exact new counter value and allocated range synchronously against `val`
            // on a cloned `RowIdAllocator` so an aborted retry never mutates `alloc`.
            let mut probe = alloc.clone();
            let now = Instant::now();
            struct SingleValAcc<'a>(&'a mut i64);
            impl IdAccessor for SingleValAcc<'_> {
                fn get(&mut self) -> Result<i64, Error> {
                    Ok(*self.0)
                }
                fn inc(&mut self, step: i64) -> Result<i64, Error> {
                    *self.0 = self.0.checked_add(step).ok_or_else(|| {
                        tidb_base::errors::new("row-ID counter overflow during refill")
                    })?;
                    Ok(*self.0)
                }
            }
            let mut run_once = |f: &mut dyn FnMut(&mut dyn IdAccessor) -> Result<(), Error>| {
                f(&mut SingleValAcc(&mut val))
            };
            let range = match probe.alloc(count, 1, 1, now, &mut run_once) {
                Ok(r) => r,
                Err(e) => {
                    let _ = txn.rollback().await;
                    return Err(e);
                }
            };

            let new_bytes = val.to_string().into_bytes();
            if old.as_deref() != Some(new_bytes.as_slice())
                && let Err(e) = txn.put(meta_key.clone(), new_bytes).await
            {
                let _ = txn.rollback().await;
                return Err(tidb_base::errors::new(e.to_string()));
            }
            match txn.commit().await {
                Ok(_) => {
                    *alloc = probe;
                    return Ok(range);
                }
                Err(e) if is_write_conflict(&e) => {
                    let _ = txn.rollback().await;
                    last_err = Some(e);
                }
                Err(e) => {
                    let _ = txn.rollback().await;
                    return Err(tidb_base::errors::new(e.to_string()));
                }
            }
        }
        Err(tidb_base::errors::new(
            last_err
                .map(|e| e.to_string())
                .unwrap_or_else(|| "row-ID meta allocation retries exhausted".to_owned()),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use tidb_infoschema::structure::new_structure;
    use tidb_kv::key::Key;
    use tidb_kv::kv::{
        BatchGetOption, BatchGetter, GetOption, Getter, Iterator as KvIterator, KvFuture,
        OptionValue, Retriever, Snapshot, ValueEntry,
    };

    struct EmptySnap;
    impl Getter for EmptySnap {
        fn get<'a>(
            &'a self,
            _: &'a tidb_kv::Context,
            _: &'a Key,
            _: &'a [GetOption],
        ) -> KvFuture<'a, ValueEntry> {
            Box::pin(async { Err(tidb_kv::error::ErrNotExist.clone()) })
        }
    }
    impl BatchGetter for EmptySnap {
        fn batch_get<'a>(
            &'a self,
            _: &'a tidb_kv::Context,
            _: &'a [Key],
            _: &'a [BatchGetOption],
        ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
            Box::pin(async { Ok(HashMap::new()) })
        }
    }
    impl Retriever for EmptySnap {
        fn iter<'a: 'f, 'f>(
            &'a self,
            _: &'f Key,
            _: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            unimplemented!()
        }
        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            _: &'f Key,
            _: &'f Key,
        ) -> KvFuture<'f, Box<dyn KvIterator + 'a>> {
            unimplemented!()
        }
    }
    impl Snapshot for EmptySnap {
        fn set_option(&self, _: isize, _: OptionValue) {}
    }

    #[test]
    fn meta_hash_data_key_matches_tx_structure() {
        let _ = BTreeMap::<Vec<u8>, Vec<u8>>::new();
        let s = new_structure(Arc::new(EmptySnap), b"m");
        assert_eq!(
            encode_meta_hash_data_key(&db_key_of(1), &table_key_of(42)),
            s.encode_hash_data_key(&db_key_of(1), &table_key_of(42)),
        );
        assert_eq!(
            encode_meta_hash_data_key(&db_key_of(1), b"TID:42"),
            s.encode_hash_data_key(&db_key_of(1), b"TID:42"),
        );
    }

    #[test]
    fn lock_wait_timeout_maps_to_err_lock_wait_timeout_1205() {
        let err = classify_tikv_err(tikv_client::Error::BackoffExhausted {
            kind: BackoffType::TikvLockFast,
            last: Box::new(tikv_client::Error::StringError("lock wait".to_owned())),
        });
        match err {
            BindInfoTxnError::LockWaitTimeout(base) => {
                assert_eq!(base.code(), tidb_base::errno::ErrLockWaitTimeout as isize);
                assert!(base.to_string().contains("Lock wait timeout exceeded"));
            }
            other => panic!("expected LockWaitTimeout(1205), got {other:?}"),
        }
    }
}
