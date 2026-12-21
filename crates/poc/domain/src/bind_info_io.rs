//! Control-plane TiKV backend for `mysql.bind_info` pessimistic writes (`D13.2` Slice 4,
//! Decision 1B, `specs/D13.2-sql-binding/spec.md` §1.4).
//!
//! Implements [`BindInfoStore`] and [`BindInfoWriteTxn`] directly over
//! `Arc<tikv_client::TransactionClient>` (leaving `TikvTxn` read-only) with 100% async I/O
//! (no `block_on`):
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
use poc_kv::is_write_conflict;
use tidb_base::Error;
use tidb_domain::bind_info_write::{BindInfoStore, BindInfoTxnError, BindInfoWriteTxn};
use tidb_kv::context::RequestSource;
use tidb_kv::option::InternalTxnBindInfo;
use tidb_meta::keys;
use tidb_store::copr::tikv::get_request_source;
use tidb_systable::autoid::{IdAccessor, RowIdAllocator};
use tikv_client::metrics::BackoffType;
use tikv_client::{
    Backoff, CheckLevel, RetryOptions, Timestamp, TransactionClient, TransactionOptions,
};

/// Default backoff budget for control-plane `mysql.bind_info` region/lock resolution (ms).
const BIND_INFO_BACKOFF_BUDGET_MS: u64 = 20_000;
/// Batch size for paginated current-read snapshot scans.
const BIND_INFO_SCAN_BATCH_SIZE: u32 = 1024;
/// Retry limit for optimistic meta row-ID counter transactions (`kv.RunInNewTxn` default 100).
const META_TXN_RETRIES: usize = 100;

// glue: wire request_source matching Go kv.WithInternalSourceType(ctx, kv.InternalTxnBindInfo)
fn bind_info_wire_request_source() -> String {
    let src = RequestSource {
        request_source_internal: true,
        request_source_type: InternalTxnBindInfo.to_owned(),
        ..Default::default()
    };
    get_request_source(&src)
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
    let base = tidb_base::errors::new(err.to_string());
    match class {
        2 => BindInfoTxnError::LockWaitTimeout(base),
        1 => BindInfoTxnError::Retryable(base),
        _ => BindInfoTxnError::Fatal(base),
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
        let key = keys::hash_data_key(&keys::db_key(db_id), &keys::table_key(table_id));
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
        let key = keys::hash_data_key(&keys::db_key(db_id), &keys::table_key(table_id));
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
        // (matching Go `meta.AutoIDAccessor.Inc`, zero `block_on` calls).
        let meta_key =
            keys::hash_data_key(&keys::db_key(db_id), format!("TID:{table_id}").as_bytes());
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
                Some(v) => std::str::from_utf8(v)
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| tidb_base::errors::new("bad row-ID counter"))?,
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
