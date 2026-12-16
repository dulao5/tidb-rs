//! go-file: pkg/store/helper/helper.go
//!
//! TiKV MVCC helper (`NewHelper`, `Helper.GetMvccByEncodedKey`, and
//! `Helper.GetMvccByEncodedKeyWithTS`, D07.1 Part 2b + D08.9 MISC5b-2).
//!
//! Region routing, `RegionMiss` retries, single-lock resolution (`ForRead = false, Lite = true`),
//! and low-resolution TSO caching are provided by `dulao5/client-rust` (`ADR 0008`, `CR-PR2`).
//! The remaining PD-HTTP / HotRegion / `RegionFrameRange` / TiFlash helpers in Go `helper.go`
//! are deferred per `specs/D07.1-store/spec.md` §1.2 (Rule 11).

use std::sync::Arc;

use futures::future::BoxFuture;
use tidb_base::{Error, errors, redact};
use tidb_kv::kv::{
    MvccGetByKeyResponse, MvccInfo, MvccInfoDetail, MvccLockDetail, MvccValueDetail, MvccWrite,
    MvccWriteDetail, MvccWriteType,
};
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
    backend: Arc<dyn MvccBackend>,
    max_backoff_ms: u64,
}

/// NewHelper gets a Helper from Storage.
// go: NewHelper L2 (wraps TikvStore's client-rust KVStore instead of Go Storage and RegionCache; ADR 0008)
pub fn new_helper(store: &TikvStore) -> Helper {
    Helper {
        backend: Arc::clone(store.kv_store()) as Arc<dyn MvccBackend>,
        max_backoff_ms: MAX_BACKOFF_TIMEOUT_FOR_MVCC_GET,
    }
}

impl Helper {
    #[cfg(test)]
    fn with_backend(backend: Arc<dyn MvccBackend>) -> Self {
        Self {
            backend,
            max_backoff_ms: MAX_BACKOFF_TIMEOUT_FOR_MVCC_GET,
        }
    }

    #[cfg(test)]
    fn with_backend_and_budget(backend: Arc<dyn MvccBackend>, max_backoff_ms: u64) -> Self {
        Self {
            backend,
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
        let mut bo = Backoff::time_budget(self.max_backoff_ms).start();
        if start_ts > 0 {
            bo = bo.with_txn_start_ts(start_ts);
        }

        loop {
            let mvcc_resp = match self
                .backend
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
                let latest_ts = match self.backend.low_resolution_ts_or_refresh().await {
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
                let ms_before_expired = self
                    .backend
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
}
