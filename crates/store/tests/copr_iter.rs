//! The coprocessor iterator, workers and response handling (D07.2 part 2) against a mock
//! TiKV store: what Go's `copr_test` package checks with mockstore (keep order, region
//! errors rebuilding the tasks, locks, paging, other errors, the lite worker).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tidb_base::errors::Error;
use tidb_kv::kv::{
    ClientSendOption, ReqTypeDAG, Request, new_non_paritioned_key_ranges_with_hint,
    new_non_partitioned_key_ranges,
};
use tidb_kv::option::ReplicaReadType;
use tidb_kv::{Key, KeyRange};
use tidb_store::copr::coprocessor::{CopResponse, build_key_ranges};
use tidb_store::copr::coprocessor_cache::{CoprCache, new_copr_cache};
use tidb_store::copr::store::new_store_with_cache;
use tidb_store::copr::tikv::*;
use tikv_client::proto::{coprocessor, errorpb, kvrpcpb};

type Hook =
    dyn Fn(&MockStore, &coprocessor::Request, RegionVerID) -> coprocessor::Response + Send + Sync;

type TiDBHook =
    dyn Fn(&coprocessor::Request, &str) -> Result<coprocessor::Response, Error> + Send + Sync;

/// (id, start, end, ver).
type MockRegion = (u64, Vec<u8>, Vec<u8>, u64);

struct MockStore {
    /// In key order.
    regions: Mutex<Vec<MockRegion>>,
    hook: Box<Hook>,
    tidb_hook: Option<Box<TiDBHook>>,
    tidb_addrs: Mutex<Vec<String>>,
    resolved: AtomicUsize,
    sends: AtomicUsize,
    replica_reads: Mutex<Vec<tikv_client::ReplicaRead>>,
    /// The stale-read setting of each request (`CopStaleRead`).
    stale_reads: Mutex<Vec<tikv_client::CopStaleRead>>,
    region_miss_backoffs: Arc<AtomicUsize>,
    send_delay: Option<Duration>,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
    /// Buckets of every region, served when the caller asks for them (`WithNeedBuckets`).
    buckets: Mutex<Option<tikv_client::proto::metapb::Buckets>>,
    /// `UpdateBucketsIfNeeded` calls.
    bucket_updates: Mutex<Vec<(RegionVerID, u64)>>,
    /// If set, `send_req_ctx` returns an error once `sends >= threshold`.
    fail_send_after: Option<usize>,
    /// If true, the first `send_req_ctx` records a `txnLockFast` backoff on `bo` before returning.
    backoff_on_first_send: std::sync::atomic::AtomicBool,
    /// If true, resolving a lock backs off (`txnNotFound`, 50 ms) before the wait for it.
    backoff_in_resolving: std::sync::atomic::AtomicBool,
}

impl MockStore {
    fn new(
        splits: &[&[u8]],
        hook: impl Fn(&MockStore, &coprocessor::Request, RegionVerID) -> coprocessor::Response
        + Send
        + Sync
        + 'static,
    ) -> MockStore {
        let mut bounds: Vec<Vec<u8>> = vec![vec![]];
        bounds.extend(splits.iter().map(|s| s.to_vec()));
        bounds.push(vec![]);
        let regions = (0..bounds.len() - 1)
            .map(|i| (i as u64 + 1, bounds[i].clone(), bounds[i + 1].clone(), 1))
            .collect();
        MockStore {
            regions: Mutex::new(regions),
            hook: Box::new(hook),
            tidb_hook: None,
            tidb_addrs: Mutex::new(Vec::new()),
            resolved: AtomicUsize::new(0),
            sends: AtomicUsize::new(0),
            replica_reads: Mutex::new(Vec::new()),
            stale_reads: Mutex::new(Vec::new()),
            region_miss_backoffs: Arc::new(AtomicUsize::new(0)),
            send_delay: None,
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
            buckets: Mutex::new(None),
            bucket_updates: Mutex::new(Vec::new()),
            fail_send_after: None,
            backoff_on_first_send: std::sync::atomic::AtomicBool::new(false),
            backoff_in_resolving: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Splits the region holding `key` at `key` (new id, both halves get a new version).
    fn split(&self, key: &[u8]) {
        let mut rs = self.regions.lock().unwrap();
        let next_id = rs.iter().map(|r| r.0).max().unwrap() + 1;
        let i = rs
            .iter()
            .position(|r| r.1.as_slice() <= key && (r.2.is_empty() || key < r.2.as_slice()))
            .unwrap();
        let (id, start, end, ver) = rs[i].clone();
        rs[i] = (id, start, key.to_vec(), ver + 1);
        rs.insert(i + 1, (next_id, key.to_vec(), end, ver + 1));
    }

    fn current(&self, region: RegionVerID) -> bool {
        self.regions
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.0 == region.id && r.3 == region.ver)
    }
}

struct Bo {
    misses: Arc<AtomicUsize>,
    total_sleep_ms: i64,
    backoff_times: HashMap<String, isize>,
    backoff_sleep_ms: HashMap<String, isize>,
}

impl Bo {
    fn new(misses: Arc<AtomicUsize>) -> Self {
        Self {
            misses,
            total_sleep_ms: 0,
            backoff_times: HashMap::new(),
            backoff_sleep_ms: HashMap::new(),
        }
    }

    fn record(&mut self, name: &str, sleep_ms: i64) {
        self.total_sleep_ms += sleep_ms;
        *self.backoff_times.entry(name.to_owned()).or_insert(0) += 1;
        *self.backoff_sleep_ms.entry(name.to_owned()).or_insert(0) += sleep_ms as isize;
    }
}

impl Backoffer for Bo {
    async fn backoff_region_miss(&mut self, err: Error) -> Result<(), Error> {
        if self.misses.fetch_add(1, Ordering::SeqCst) > 20 {
            return Err(err);
        }
        self.record("regionMiss", 2);
        Ok(())
    }
    async fn backoff_with_max_sleep_txn_lock_fast(
        &mut self,
        ms: i64,
        _err: Error,
    ) -> Result<(), Error> {
        self.record("txnLockFast", ms.max(1));
        Ok(())
    }
    fn get_total_sleep(&self) -> i64 {
        self.total_sleep_ms
    }
    fn get_backoff_times(&self) -> HashMap<String, isize> {
        self.backoff_times.clone()
    }
    fn get_backoff_sleep_ms(&self) -> HashMap<String, isize> {
        self.backoff_sleep_ms.clone()
    }
}

impl TiKVRegionCache for MockStore {
    type Backoffer = Bo;

    async fn batch_locate_key_ranges(
        &self,
        _bo: &mut Bo,
        key_ranges: &[KeyRange],
        _need_leader: bool,
        need_buckets: bool,
    ) -> Result<Vec<KeyLocation>, Error> {
        let rs = self.regions.lock().unwrap().clone();
        let buckets = if need_buckets {
            self.buckets.lock().unwrap().clone().map(Arc::new)
        } else {
            None
        };
        let mut out: Vec<KeyLocation> = Vec::new();
        for kr in key_ranges {
            let mut idx = rs
                .iter()
                .position(|r| r.1 <= kr.start_key.0 && (r.2.is_empty() || kr.start_key.0 < r.2))
                .unwrap();
            loop {
                let r = &rs[idx];
                let loc = KeyLocation {
                    region: RegionVerID::new(r.0, 0, r.3),
                    start_key: r.1.clone(),
                    end_key: r.2.clone(),
                    buckets: buckets.clone(),
                };
                if out.last().is_none_or(|l| l.region != loc.region) {
                    out.push(loc);
                }
                let e = &kr.end_key.0;
                let contains_by_end =
                    r.1.as_slice() < e.as_slice() && (r.2.is_empty() || e <= &r.2);
                if contains_by_end || idx + 1 == rs.len() {
                    break;
                }
                idx += 1;
            }
        }
        Ok(out)
    }

    async fn get_tikv_rpc_context(
        &self,
        _bo: &mut Bo,
        id: RegionVerID,
        _replica_read: ReplicaReadType,
        _seed: u32,
    ) -> Result<Option<RPCContext>, Error> {
        Ok(Some(RPCContext {
            region: id,
            store_id: 1,
            ..Default::default()
        }))
    }

    async fn update_buckets_if_needed(&self, region: RegionVerID, latest_buckets_ver: u64) {
        self.bucket_updates
            .lock()
            .unwrap()
            .push((region, latest_buckets_ver));
    }
}

struct Helper(Arc<MockStore>);

impl ClientHelper for Helper {
    type Backoffer = Bo;

    async fn send_req_ctx(
        &self,
        bo: &mut Bo,
        req: coprocessor::Request,
        region: RegionVerID,
        _timeout: Duration,
        replica_read: tikv_client::ReplicaRead,
        stale_read: tikv_client::CopStaleRead,
        stats: Option<&ReqStats>,
    ) -> Result<(coprocessor::Response, Option<RPCContext>, String), Error> {
        let cur = self.0.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.0.max_in_flight.fetch_max(cur, Ordering::SeqCst);
        struct InFlightGuard<'a>(&'a AtomicUsize);
        impl Drop for InFlightGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let _guard = InFlightGuard(&self.0.in_flight);
        if let Some(stats) = stats {
            stats.lock().unwrap().record_rpc_runtime_stats("Cop", 1);
        }
        if let Some(delay) = self.0.send_delay {
            tokio::time::sleep(delay).await;
        }
        let send_idx = self.0.sends.fetch_add(1, Ordering::SeqCst) + 1;
        self.0.replica_reads.lock().unwrap().push(replica_read);
        self.0.stale_reads.lock().unwrap().push(stale_read);
        if self.0.backoff_on_first_send.swap(false, Ordering::SeqCst) {
            bo.backoff_with_max_sleep_txn_lock_fast(3, Error::plain("retry"))
                .await?;
        }
        if self.0.fail_send_after.is_some_and(|n| send_idx >= n) {
            return Err(Error::plain("injected send error"));
        }
        if !self.0.current(region) {
            // SendReqCtx's genRegionErrorResp for a stale epoch.
            return Ok((
                coprocessor::Response {
                    region_error: Some(Box::new(errorpb::Error {
                        epoch_not_match: Some(Default::default()),
                        ..Default::default()
                    })),
                    ..Default::default()
                },
                None,
                String::new(),
            ));
        }
        let resp = (self.0.hook)(&self.0, &req, region);
        Ok((
            resp,
            Some(RPCContext {
                region,
                addr: "store1".into(),
                ..Default::default()
            }),
            "store1".into(),
        ))
    }

    async fn send_tidb_cop_req(
        &self,
        _bo: &mut Bo,
        req: coprocessor::Request,
        store_addr: &str,
        _timeout: Duration,
        _stats: Option<&ReqStats>,
    ) -> Result<(coprocessor::Response, Option<RPCContext>, String), Error> {
        self.0
            .tidb_addrs
            .lock()
            .unwrap()
            .push(store_addr.to_owned());
        let resp = match &self.0.tidb_hook {
            Some(h) => h(&req, store_addr)?,
            None => coprocessor::Response::default(),
        };
        Ok((
            resp,
            Some(RPCContext {
                addr: store_addr.to_owned(),
                ..Default::default()
            }),
            store_addr.to_owned(),
        ))
    }

    async fn resolve_lock_and_wait(
        &self,
        bo: &mut Bo,
        _lock: kvrpcpb::LockInfo,
    ) -> Result<(), Error> {
        if self.0.backoff_in_resolving.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(50)).await;
            bo.record("txnNotFound", 50);
        }
        // A lock wait sleeps (BackoffWithMaxSleepTxnLockFast).
        tokio::time::sleep(Duration::from_millis(3)).await;
        bo.backoff_with_max_sleep_txn_lock_fast(3, Error::plain("locked"))
            .await?;
        self.0.resolved.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// The store handed to `new_store_with_cache`: shares the mock with the helpers.
struct Shared(Arc<MockStore>);

impl TiKVRegionCache for Shared {
    type Backoffer = Bo;
    async fn batch_locate_key_ranges(
        &self,
        bo: &mut Bo,
        key_ranges: &[KeyRange],
        need_leader: bool,
        need_buckets: bool,
    ) -> Result<Vec<KeyLocation>, Error> {
        self.0
            .batch_locate_key_ranges(bo, key_ranges, need_leader, need_buckets)
            .await
    }
    async fn get_tikv_rpc_context(
        &self,
        bo: &mut Bo,
        id: RegionVerID,
        replica_read: ReplicaReadType,
        seed: u32,
    ) -> Result<Option<RPCContext>, Error> {
        self.0
            .get_tikv_rpc_context(bo, id, replica_read, seed)
            .await
    }
    async fn update_buckets_if_needed(&self, region: RegionVerID, latest_buckets_ver: u64) {
        self.0
            .update_buckets_if_needed(region, latest_buckets_ver)
            .await
    }
}

impl TiKVStore for Shared {
    type Helper = Helper;
    fn new_client_helper(&self, _start_ts: u64, _resolved: bool) -> Helper {
        Helper(self.0.clone())
    }
    fn new_backoffer(&self, _max_sleep_ms: i64, _vars: &Variables) -> Bo {
        Bo::new(self.0.region_miss_backoffs.clone())
    }
    fn check_visibility(&self, _start_ts: u64) -> Result<(), Error> {
        Ok(())
    }
}

fn describe(req: &coprocessor::Request, region: RegionVerID) -> Vec<u8> {
    let ranges: Vec<String> = req
        .ranges
        .iter()
        .map(|r| {
            format!(
                "{}-{}",
                String::from_utf8_lossy(&r.start),
                String::from_utf8_lossy(&r.end)
            )
        })
        .collect();
    format!("{}:{}", region.id, ranges.join(",")).into_bytes()
}

fn echo(_: &MockStore, req: &coprocessor::Request, region: RegionVerID) -> coprocessor::Response {
    coprocessor::Response {
        data: describe(req, region),
        ..Default::default()
    }
}

fn request(keys: &[&[u8]]) -> Request {
    Request {
        tp: ReqTypeDAG,
        start_ts: 100,
        concurrency: 3,
        key_ranges: Some(new_non_partitioned_key_ranges(build_key_ranges(keys))),
        ..Default::default()
    }
}

async fn run(mock: Arc<MockStore>, req: Request) -> Result<Vec<String>, Error> {
    run_with(mock, req, &ClientSendOption::default()).await
}

async fn run_with(
    mock: Arc<MockStore>,
    req: Request,
    option: &ClientSendOption,
) -> Result<Vec<String>, Error> {
    let store = Arc::new(new_store_with_cache(Arc::new(Shared(mock)), None, None, 0));
    let client = store.get_client();
    let mut it = client
        .build_cop_iterator(req, Variables::default(), option)
        .await?;
    it.open(option.try_cop_lite_worker.as_ref());
    let ctx = tidb_kv::Context::background();
    let mut out = Vec::new();
    loop {
        match it.next(&ctx).await {
            Ok(Some(r)) => out.push(String::from_utf8(r.get_data().to_vec()).unwrap()),
            Ok(None) => break,
            Err(e) => {
                it.close().await?;
                return Err(e);
            }
        }
    }
    it.close().await?;
    Ok(out)
}

#[tokio::test]
async fn keep_order_returns_tasks_in_key_order() {
    let mock = Arc::new(MockStore::new(&[b"g", b"n"], echo));
    let mut req = request(&[b"a", b"c", b"h", b"p"]);
    req.keep_order = true;
    let got = run(mock, req).await.unwrap();
    assert_eq!(got, vec!["1:a-c", "2:h-n", "3:n-p"]);
}

#[tokio::test]
async fn keep_order_desc_returns_tasks_in_reverse() {
    let mock = Arc::new(MockStore::new(&[b"g", b"n"], echo));
    let mut req = request(&[b"a", b"c", b"h", b"p"]);
    req.keep_order = true;
    req.desc = true;
    let got = run(mock, req).await.unwrap();
    assert_eq!(got, vec!["3:n-p", "2:h-n", "1:a-c"]);
}

#[tokio::test]
async fn unordered_returns_every_task() {
    let mock = Arc::new(MockStore::new(&[b"g", b"n"], echo));
    let req = request(&[b"a", b"z"]);
    let mut got = run(mock, req).await.unwrap();
    got.sort();
    assert_eq!(got, vec!["1:a-g", "2:g-n", "3:n-z"]);
}

#[tokio::test]
async fn tasks_split_by_bucket_send_the_bucket_version_and_refresh_newer_buckets() {
    // One region with buckets [c, f): buildCopTasks splits the range at the bucket keys
    // (SplitKeyRangesByBuckets), every task carries the buckets' version in
    // `Context.buckets_version`, and a response reporting a newer `latest_buckets_version`
    // asks the region cache to reload the buckets (handleCopResponse -> UpdateBucketsIfNeeded).
    let sent = Arc::new(Mutex::new(Vec::new()));
    let sent2 = sent.clone();
    let mock = Arc::new(MockStore::new(&[], move |m, req, region| {
        let first = req.ranges[0].start.clone();
        sent2
            .lock()
            .unwrap()
            .push(req.context.as_ref().unwrap().buckets_version);
        let mut resp = echo(m, req, region);
        // The task starting at "c" sees a newer version; the others see the same one.
        resp.latest_buckets_version = if first == b"c" { 4 } else { 3 };
        resp
    }));
    *mock.buckets.lock().unwrap() = Some(tikv_client::proto::metapb::Buckets {
        region_id: 1,
        version: 3,
        keys: vec![vec![], b"c".to_vec(), b"f".to_vec(), vec![]],
        ..Default::default()
    });
    let mut req = request(&[b"a", b"z"]);
    req.keep_order = true;
    let got = run(mock.clone(), req).await.unwrap();
    assert_eq!(got, vec!["1:a-c", "1:c-f", "1:f-z"]);
    assert_eq!(*sent.lock().unwrap(), vec![3, 3, 3]);
    assert_eq!(
        *mock.bucket_updates.lock().unwrap(),
        vec![(RegionVerID::new(1, 0, 1), 4)]
    );
}

#[tokio::test]
async fn without_buckets_one_task_per_region_and_version_zero() {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let sent2 = sent.clone();
    let mock = Arc::new(MockStore::new(&[b"g"], move |m, req, region| {
        sent2
            .lock()
            .unwrap()
            .push(req.context.as_ref().unwrap().buckets_version);
        echo(m, req, region)
    }));
    let mut req = request(&[b"a", b"z"]);
    req.keep_order = true;
    let got = run(mock.clone(), req).await.unwrap();
    assert_eq!(got, vec!["1:a-g", "2:g-z"]);
    assert_eq!(*sent.lock().unwrap(), vec![0, 0]);
    assert!(mock.bucket_updates.lock().unwrap().is_empty());
}

#[tokio::test]
async fn region_error_rebuilds_the_remaining_ranges() {
    // Region 2 splits at "k" after the tasks were built: its task meets EpochNotMatch, backs
    // off BoRegionMiss and is rebuilt into two tasks (handleCopResponse).
    let split_once = Arc::new(AtomicU32::new(0));
    let s = split_once.clone();
    let mock = Arc::new(MockStore::new(&[b"g", b"n"], move |m, req, region| {
        if region.id == 2 && s.fetch_add(1, Ordering::SeqCst) == 0 {
            m.split(b"k");
            return coprocessor::Response {
                region_error: Some(Box::new(errorpb::Error {
                    epoch_not_match: Some(Default::default()),
                    ..Default::default()
                })),
                ..Default::default()
            };
        }
        echo(m, req, region)
    }));
    let mut req = request(&[b"a", b"z"]);
    req.keep_order = true;
    let got = run(mock.clone(), req).await.unwrap();
    assert_eq!(got, vec!["1:a-g", "2:g-k", "4:k-n", "3:n-z"]);
    assert_eq!(mock.region_miss_backoffs.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn lock_is_resolved_then_retried_with_the_fallback_flag() {
    let calls = Arc::new(AtomicU32::new(0));
    let c = calls.clone();
    let mock = Arc::new(MockStore::new(&[], move |m, req, region| {
        if c.fetch_add(1, Ordering::SeqCst) == 0 {
            return coprocessor::Response {
                locked: Some(Box::new(kvrpcpb::LockInfo {
                    lock_version: 90,
                    key: b"b".to_vec(),
                    ..Default::default()
                })),
                ..Default::default()
            };
        }
        echo(m, req, region)
    }));
    let got = run(mock.clone(), request(&[b"a", b"c"])).await.unwrap();
    assert_eq!(got, vec!["1:a-c"]);
    assert_eq!(mock.resolved.load(Ordering::SeqCst), 1);
    assert_eq!(mock.sends.load(Ordering::SeqCst), 2);
}

/// The request that met the lock and the resolving of the lock belong to the response that ends
/// the task (`worker.kvclient.Stats` stays until `collectKVClientRuntimeStats` takes it), and the
/// next task starts again from nothing.
#[tokio::test]
async fn request_stats_go_with_the_response_that_ends_the_task() {
    let calls = Arc::new(AtomicU32::new(0));
    let c = calls.clone();
    let mock = Arc::new(MockStore::new(&[b"b"], move |m, req, region| {
        if c.fetch_add(1, Ordering::SeqCst) == 0 {
            return coprocessor::Response {
                locked: Some(Box::new(kvrpcpb::LockInfo {
                    lock_version: 90,
                    key: b"a".to_vec(),
                    ..Default::default()
                })),
                ..Default::default()
            };
        }
        echo(m, req, region)
    }));
    mock.backoff_in_resolving.store(true, Ordering::SeqCst);
    let store = Arc::new(new_store_with_cache(
        Arc::new(Shared(mock.clone())),
        None,
        None,
        0,
    ));
    let mut req = request(&[b"a", b"c"]);
    req.concurrency = 1;
    let mut it = store
        .get_client()
        .build_cop_iterator(req, Variables::default(), &stats_on())
        .await
        .unwrap();
    it.open(None);
    let ctx = tidb_kv::Context::background();
    let mut got = Vec::new();
    let mut resolving = 0;
    while let Some(r) = it.next(&ctx).await.unwrap() {
        let stats = r
            .get_cop_runtime_stats()
            .unwrap()
            .req_stats
            .clone()
            .unwrap();
        for s in &stats.rpc_stats_list {
            if s.cmd == "ResolveLock" {
                resolving += s.consume;
            }
        }
        got.push((
            stats.get_cmd_rpc_count("Cop"),
            stats.get_cmd_rpc_count("ResolveLock"),
        ));
    }
    assert_eq!(got, vec![(2, 1), (1, 0)]);
    // As client-go, the time has the backoffs of the resolving (50 ms).
    assert!(resolving >= 50_000_000, "ResolveLock took {resolving} ns");
}

/// A stale read's coprocessor request (`req.IsStaleness`) is sent as client-go's stale read
/// (`EnableStaleWithMixedReplicaRead`), and after a lock the task's retry is a leader read
/// (`DisableStaleReadMeetLock`, coprocessor.go:1375-1379, :1576), not an error.
#[tokio::test]
async fn stale_read_is_sent_stale_then_falls_back_after_a_lock() {
    let calls = Arc::new(AtomicU32::new(0));
    let c = calls.clone();
    let mock = Arc::new(MockStore::new(&[], move |m, req, region| {
        if c.fetch_add(1, Ordering::SeqCst) == 0 {
            return coprocessor::Response {
                locked: Some(Box::new(kvrpcpb::LockInfo {
                    lock_version: 90,
                    key: b"b".to_vec(),
                    ..Default::default()
                })),
                ..Default::default()
            };
        }
        echo(m, req, region)
    }));
    let mut req = request(&[b"a", b"c"]);
    req.is_staleness = true;
    let got = run(mock.clone(), req).await.unwrap();
    assert_eq!(got, vec!["1:a-c"]);
    assert_eq!(mock.resolved.load(Ordering::SeqCst), 1);
    assert_eq!(mock.sends.load(Ordering::SeqCst), 2);
    use tikv_client::CopStaleRead::*;
    assert_eq!(
        *mock.stale_reads.lock().unwrap(),
        vec![StaleWithMixed, MeetLockFallback]
    );
}

/// Go sets `DisableStaleReadMeetLock` on any task that met a lock, not only a stale one
/// (coprocessor.go:1375, :1576): a follower read retries the locked task as a leader read.
/// A request that is not stale and met no lock is sent as before.
#[tokio::test]
async fn a_task_that_met_a_lock_retries_as_a_leader_read() {
    use tidb_kv::option::ReplicaReadFollower;
    use tikv_client::CopStaleRead::*;
    let calls = Arc::new(AtomicU32::new(0));
    let c = calls.clone();
    let mock = Arc::new(MockStore::new(&[], move |m, req, region| {
        if c.fetch_add(1, Ordering::SeqCst) == 0 {
            return coprocessor::Response {
                locked: Some(Box::new(kvrpcpb::LockInfo {
                    lock_version: 90,
                    key: b"b".to_vec(),
                    ..Default::default()
                })),
                ..Default::default()
            };
        }
        echo(m, req, region)
    }));
    let mut req = request(&[b"a", b"c"]);
    req.replica_read = ReplicaReadFollower;
    let got = run(mock.clone(), req).await.unwrap();
    assert_eq!(got, vec!["1:a-c"]);
    assert_eq!(
        *mock.stale_reads.lock().unwrap(),
        vec![Off, MeetLockFallback]
    );

    let mock = Arc::new(MockStore::new(&[], echo));
    run(mock.clone(), request(&[b"a", b"c"])).await.unwrap();
    assert_eq!(*mock.stale_reads.lock().unwrap(), vec![Off]);
}

#[tokio::test]
async fn paging_continues_after_the_reported_range_with_a_growing_page() {
    let sizes = Arc::new(Mutex::new(Vec::new()));
    let sz = sizes.clone();
    let mock = Arc::new(MockStore::new(&[], move |_m, req, region| {
        sz.lock().unwrap().push(req.paging_size);
        let first = &req.ranges[0].start;
        // Each page covers up to the next letter.
        let end = vec![first[0] + 1];
        coprocessor::Response {
            data: describe(req, region),
            range: Some(coprocessor::KeyRange {
                start: first.clone(),
                end,
            }),
            ..Default::default()
        }
    }));
    let mut req = request(&[b"a", b"d"]);
    req.keep_order = true;
    req.paging.enable = true;
    req.paging.min_paging_size = 128;
    req.paging.max_paging_size = 50000;
    let got = run(mock, req).await.unwrap();
    assert_eq!(got, vec!["1:a-d", "1:b-d", "1:c-d"]);
    assert_eq!(*sizes.lock().unwrap(), vec![128, 256, 512]);
}

#[tokio::test]
async fn write_conflict_other_error_is_err_write_conflict() {
    let mock = Arc::new(MockStore::new(&[], |_, _, _| coprocessor::Response {
        other_error: "write conflict on key".into(),
        ..Default::default()
    }));
    let err = run(mock, request(&[b"a", b"c"])).await.unwrap_err();
    assert_eq!(err.code(), tidb_base::errno::ErrWriteConflict as isize);
}

#[tokio::test]
async fn other_error_ends_the_iterator() {
    let mock = Arc::new(MockStore::new(&[], |_, _, _| coprocessor::Response {
        other_error: "boom".into(),
        ..Default::default()
    }));
    let err = run(mock, request(&[b"a", b"c"])).await.unwrap_err();
    assert!(err.to_string().contains("other error: boom"), "{err}");
}

#[tokio::test]
async fn lite_worker_serves_a_single_task_without_workers() {
    let mock = Arc::new(MockStore::new(&[], echo));
    let flag = Arc::new(AtomicU32::new(0));
    let option = ClientSendOption {
        try_cop_lite_worker: Some(flag.clone()),
        ..Default::default()
    };
    let got = run_with(mock, request(&[b"a", b"c"]), &option)
        .await
        .unwrap();
    assert_eq!(got, vec!["1:a-c"]);
    // Released once its tasks are done.
    assert_eq!(flag.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn start_key_is_the_paging_range_or_the_first_range() {
    let r = CopResponse {
        start_key: Key(b"x".to_vec()),
        ..Default::default()
    };
    assert_eq!(r.get_start_key().0, b"x");
    assert_eq!(r.mem_size(), r.start_key.0.capacity() as i64);
}

/// Dropping the iterator mid-stream (N3 cancellation, or an executor returning early with
/// `?`) stops the workers: a task stuck on a live lock stops hitting the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_the_iterator_stops_the_workers() {
    let mock = Arc::new(MockStore::new(&[b"g"], |m, req, region| {
        if region.id == 2 {
            // Always locked: resolve, retry, forever (the mock backoffer never runs out).
            return coprocessor::Response {
                locked: Some(Box::new(kvrpcpb::LockInfo {
                    lock_version: 90,
                    ..Default::default()
                })),
                ..Default::default()
            };
        }
        echo(m, req, region)
    }));
    let store = Arc::new(new_store_with_cache(
        Arc::new(Shared(mock.clone())),
        None,
        None,
        0,
    ));
    let client = store.get_client();
    let mut it = client
        .build_cop_iterator(
            request(&[b"a", b"z"]),
            Variables::default(),
            &ClientSendOption::default(),
        )
        .await
        .unwrap();
    it.open(None);
    let first = it
        .next(&tidb_kv::Context::background())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.get_data(), b"1:a-g");
    // Region 2's worker is looping on its lock.
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(mock.sends.load(Ordering::SeqCst) > 2);
    drop(it);
    tokio::time::sleep(Duration::from_millis(20)).await;
    let after_drop = mock.sends.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        mock.sends.load(Ordering::SeqCst),
        after_drop,
        "workers still sending after drop"
    );
}

/// The kill signal of the statement (`Variables.Killed`, the session's `SQLKiller.Signal`,
/// VS1-14) stops the workers: `copIteratorWorker.finished()` reads it before each task and
/// each retry, so a task stuck on a live lock stops hitting the store once KILL arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kill_signal_stops_the_workers() {
    let mock = Arc::new(MockStore::new(&[b"g"], |m, req, region| {
        if region.id == 2 {
            return coprocessor::Response {
                locked: Some(Box::new(kvrpcpb::LockInfo {
                    lock_version: 90,
                    ..Default::default()
                })),
                ..Default::default()
            };
        }
        echo(m, req, region)
    }));
    let store = Arc::new(new_store_with_cache(
        Arc::new(Shared(mock.clone())),
        None,
        None,
        0,
    ));
    let client = store.get_client();
    let killed = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let vars = Variables {
        killed: Some(Arc::clone(&killed)),
        ..Variables::default()
    };
    let mut it = client
        .build_cop_iterator(request(&[b"a", b"z"]), vars, &ClientSendOption::default())
        .await
        .unwrap();
    it.open(None);
    let first = it
        .next(&tidb_kv::Context::background())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.get_data(), b"1:a-g");
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(mock.sends.load(Ordering::SeqCst) > 2);
    killed.store(1, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(20)).await;
    let after_kill = mock.sends.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        mock.sends.load(Ordering::SeqCst),
        after_kill,
        "workers still sending after KILL"
    );
    drop(it);
}

/// D07.3 spec §4.3 & §9.2: `distsql::select` uses `CopClient::send_async` to build and open
/// `CopIterator` eagerly, so `get_select_result_concurrency` returns `(concurrency, small)`
/// before the first `next()`, `kvrpcpb::Context.resource_group_tag` carries the table ID and
/// row label, and `LazyCopResponse::close` caches `build_task_elapsed` so `selectResult.close`
/// still registers it after `resp.close()`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn distsql_select_eager_concurrency_tagger_and_post_close_stats() {
    use protobuf::Message;
    use tidb_execdetails::execdetails::RuntimeStatsColl;
    use tidb_kv::copr::new_resource_group_tag_builder;
    use tidb_sessionctx::distsql_ctx::DistSQLContext;
    use tidb_store::distsql::{
        RequestBuilder, get_select_result_concurrency, select_with_runtime_stats,
    };

    let captured_tags: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
    let tags_for_hook = Arc::clone(&captured_tags);

    let row_key_1 = tidb_tablecodec::tablecodec::encode_row_key(15, &[0x80, 0, 0, 0, 0, 0, 0, 1]);
    let row_key_2 = tidb_tablecodec::tablecodec::encode_row_key(15, &[0x80, 0, 0, 0, 0, 0, 0, 5]);
    let row_key_3 = tidb_tablecodec::tablecodec::encode_row_key(15, &[0x80, 0, 0, 0, 0, 0, 0, 9]);

    let mock = Arc::new(MockStore::new(
        &[row_key_2.0.as_slice()],
        move |_, req, _| {
            if let Some(ctx) = &req.context {
                tags_for_hook
                    .lock()
                    .unwrap()
                    .push(ctx.resource_group_tag.clone());
            }
            let mut sr = tipb::SelectResponse::default();
            sr.set_encode_type(tipb::EncodeType::TypeChunk);
            let mut c = tipb::Chunk::default();
            c.set_rows_data(Vec::new());
            sr.mut_chunks().push(c);
            coprocessor::Response {
                data: sr.write_to_bytes().unwrap(),
                ..Default::default()
            }
        },
    ));
    let store = Arc::new(new_store_with_cache(Arc::new(Shared(mock)), None, None, 0));
    let client: Arc<dyn tidb_kv::kv::Client> = Arc::new(store.get_client());
    let coll = Arc::new(RuntimeStatsColl::default());
    let mut dctx = DistSQLContext {
        client: Some(client),
        dist_sql_concurrency: 15,
        runtime_stats_coll: Some(Arc::clone(&coll)),
        resource_group_tagger: Some(Arc::new(new_resource_group_tag_builder())),
        ..Default::default()
    };
    dctx.enable_chunk_rpc = true;

    // 2 regions -> concurrency clamped from 15 to 2 immediately upon select()!
    let req = RequestBuilder::default()
        .set_key_ranges(vec![KeyRange {
            start_key: row_key_1,
            end_key: row_key_3,
        }])
        .set_dag_request(tipb::DagRequest::default())
        .set_from_session_vars(&dctx)
        .build()
        .unwrap();

    let mut sr = select_with_runtime_stats(
        &tidb_kv::Context::background(),
        Arc::new(dctx),
        &req,
        Vec::new(),
        Vec::new(),
        10,
    )
    .await
    .unwrap();

    // Eager CopIterator build: concurrency is already clamped to 2 BEFORE first next()!
    assert_eq!(get_select_result_concurrency(sr.as_ref()), Some((2, 0)));

    // Drain raw responses so workers actually send requests with resource_group_tag.
    let mut count = 0;
    while sr
        .next_raw(&tidb_kv::Context::background())
        .await
        .unwrap()
        .is_some()
    {
        count += 1;
    }
    assert_eq!(count, 2);
    sr.close().unwrap();

    let tags = captured_tags.lock().unwrap();
    assert_eq!(tags.len(), 2);
    for raw in tags.iter() {
        let mut tag = tipb::ResourceGroupTag::default();
        tag.merge_from_bytes(raw).unwrap();
        assert_eq!(tag.get_table_id(), 15);
        assert_eq!(
            tag.get_label(),
            tipb::ResourceGroupTagLabel::ResourceGroupTagLabelRow
        );
    }
}

/// D07.3 spec §2.2: `kv::Request.copr_request_rate_limit` caps aggregate in-flight cop
/// requests across workers/readers, is exposed via `CopIterator::get_request_rate_limit`,
/// and releases tokens on completion, error, and cancellation/drop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copr_request_rate_limit_caps_inflight_and_releases_tokens() {
    let mut mock = MockStore::new(&[b"d", b"h", b"m"], echo);
    mock.send_delay = Some(Duration::from_millis(15));
    let mock = Arc::new(mock);

    let rl = Arc::new(RateLimit::new(1));
    let store = Arc::new(new_store_with_cache(
        Arc::new(Shared(mock.clone())),
        None,
        None,
        0,
    ));
    let client = store.get_client();

    let mut req = request(&[b"a", b"z"]);
    req.concurrency = 4;
    req.copr_request_rate_limit = Some(Arc::clone(&rl));

    let mut it = client
        .build_cop_iterator(req, Variables::default(), &ClientSendOption::default())
        .await
        .unwrap();
    assert!(
        it.get_request_rate_limit()
            .is_some_and(|r| Arc::ptr_eq(r, &rl))
    );
    it.open(None);

    let ctx = tidb_kv::Context::background();
    let mut got = Vec::new();
    while let Some(r) = it.next(&ctx).await.unwrap() {
        got.push(String::from_utf8(r.get_data().to_vec()).unwrap());
    }
    it.close().await.unwrap();
    got.sort();
    assert_eq!(got, vec!["1:a-d", "2:d-h", "3:h-m", "4:m-z"]);
    assert_eq!(
        mock.max_in_flight.load(Ordering::SeqCst),
        1,
        "RateLimit(1) must cap concurrent in-flight cop requests to 1"
    );

    // Token must be available again (all tokens released).
    let (_tx, mut done) = tokio::sync::watch::channel(false);
    assert!(!rl.get_token(&mut done).await);
    rl.put_token();

    // Error path must also release the token via drop guard.
    let err_mock = Arc::new(MockStore::new(&[b"d"], |_, _, _| coprocessor::Response {
        other_error: "boom".into(),
        ..Default::default()
    }));
    let err_store = Arc::new(new_store_with_cache(
        Arc::new(Shared(err_mock)),
        None,
        None,
        0,
    ));
    let mut err_req = request(&[b"a", b"z"]);
    err_req.concurrency = 2;
    err_req.copr_request_rate_limit = Some(Arc::clone(&rl));
    let mut err_it = err_store
        .get_client()
        .build_cop_iterator(err_req, Variables::default(), &ClientSendOption::default())
        .await
        .unwrap();
    err_it.open(None);
    let _ = err_it.next(&ctx).await;
    err_it.close().await.unwrap();
    assert!(!rl.get_token(&mut done).await);
    rl.put_token();
}

#[tokio::test]
async fn cop_iterator_cancels_immediately_on_kill_cancel() {
    use tidb_memory::sqlkiller::{QueryInterrupted, SqlKiller};
    use tidb_runtime::KillCancel;

    let mut mock = MockStore::new(&[b"m"], echo);
    mock.send_delay = Some(Duration::from_secs(30));
    let mock = Arc::new(mock);

    let killer = SqlKiller::new();
    let kc = KillCancel::new(killer.signal_handle());
    let kc_hook = kc.clone();
    let killer2 = Arc::clone(&killer);
    killer.set_on_kill(Some(Box::new(move || kc_hook.notify())));

    let store = Arc::new(new_store_with_cache(Arc::new(Shared(mock)), None, None, 0));
    let vars = Variables {
        killed: Some(killer.signal_handle()),
        kill_cancel: Some(kc.clone()),
        ..Variables::default()
    };
    let mut it = store
        .get_client()
        .build_cop_iterator(request(&[b"a", b"z"]), vars, &ClientSendOption::default())
        .await
        .unwrap();
    it.open(None);

    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(15)).await;
        killer2.send_kill_signal(QueryInterrupted);
    });

    let ctx = tidb_kv::Context::background().with_kill_cancel(kc);
    let err = tokio::time::timeout(Duration::from_secs(2), it.next(&ctx))
        .await
        .expect("kill_cancel must wake CopIterator::next promptly")
        .unwrap_err();
    assert_eq!(err.code(), tidb_base::errno::ErrQueryInterrupted as isize);
    it.close().await.unwrap();
}

#[tokio::test]
async fn cop_iterator_forwards_replica_read_and_rejects_learner_with_1235() {
    use tidb_kv::copr::StoreLabel;
    use tidb_kv::option::{
        ReplicaReadClosest, ReplicaReadClosestAdaptive, ReplicaReadFollower, ReplicaReadLearner,
    };

    let ctx = &tidb_kv::Context::background();

    let run = |req: Request| async move {
        let mock = Arc::new(MockStore::new(&[], echo));
        let store = Arc::new(new_store_with_cache(
            Arc::new(Shared(Arc::clone(&mock))),
            None,
            None,
            0,
        ));
        let mut it = store
            .get_client()
            .build_cop_iterator(req, Variables::default(), &ClientSendOption::default())
            .await
            .unwrap();
        it.open(None);
        let res = it.next(ctx).await;
        it.close().await.unwrap();
        let sent = mock.replica_reads.lock().unwrap().clone();
        (res, sent)
    };

    // 1. Follower.
    let mut r_follower = request(&[b"a", b"z"]);
    r_follower.replica_read = ReplicaReadFollower;
    let (res, sent) = run(r_follower).await;
    assert!(res.unwrap().is_some());
    assert_eq!(sent, vec![tikv_client::ReplicaRead::follower()]);

    // 2. Closest with zone label.
    let mut r_closest = request(&[b"a", b"z"]);
    r_closest.replica_read = ReplicaReadClosest;
    r_closest.match_store_labels = vec![StoreLabel {
        key: "zone".into(),
        value: "z2".into(),
    }];
    let (res, sent) = run(r_closest).await;
    assert!(res.unwrap().is_some());
    assert_eq!(
        sent,
        vec![tikv_client::ReplicaRead::mixed().with_match_labels([
            tikv_client::proto::metapb::StoreLabel {
                key: "zone".into(),
                value: "z2".into(),
            }
        ])]
    );

    // 3. ClosestAdaptive without adjuster routes to leader (parity §3.1.4 item 2).
    let mut r_adaptive_no_adj = request(&[b"a", b"z"]);
    r_adaptive_no_adj.replica_read = ReplicaReadClosestAdaptive;
    let (res, sent) = run(r_adaptive_no_adj).await;
    assert!(res.unwrap().is_some());
    assert_eq!(sent, vec![tikv_client::ReplicaRead::leader()]);

    // 4. ClosestAdaptive with adjuster returning true routes to Mixed + zone label.
    let mut r_adaptive_adj = request(&[b"a", b"z"]);
    r_adaptive_adj.replica_read = ReplicaReadClosestAdaptive;
    r_adaptive_adj.closest_replica_read_adjuster = Some(Arc::new(|req, _| {
        req.match_store_labels.push(StoreLabel {
            key: "zone".into(),
            value: "z2".into(),
        });
        true
    }));
    let (res, sent) = run(r_adaptive_adj).await;
    assert!(res.unwrap().is_some());
    assert_eq!(
        sent,
        vec![tikv_client::ReplicaRead::mixed().with_match_labels([
            tikv_client::proto::metapb::StoreLabel {
                key: "zone".into(),
                value: "z2".into(),
            }
        ])]
    );

    // 5. Learner rejects explicitly with MySQL 1235 without issuing RPCs.
    let mut r_learner = request(&[b"a", b"z"]);
    r_learner.replica_read = ReplicaReadLearner;
    let (res, sent) = run(r_learner).await;
    let err = res.unwrap_err();
    assert_eq!(err.code(), tidb_base::errno::ErrNotSupportedYet as isize);
    assert!(err.to_string().contains("learner"), "{err}");
    assert!(sent.is_empty());

    // 6. A stale read with `learner` is not refused: client-go sends it as a Mixed stale read
    // (`EnableStaleWithMixedReplicaRead`, TiDB `coprocessor.go:1375-1379`); client-rust's
    // stale selector takes only the match labels (none for `learner`) from the replica read.
    let mut r_stale_learner = request(&[b"a", b"z"]);
    r_stale_learner.replica_read = ReplicaReadLearner;
    r_stale_learner.is_staleness = true;
    let (res, sent) = run(r_stale_learner).await;
    assert!(res.unwrap().is_some());
    assert_eq!(sent, vec![tikv_client::ReplicaRead::leader()]);
}

// ---------------------------------------------------------------------------------------------
// The coprocessor cache (D07.4, exception A3): Go's admission, version check and hit
// handling (`buildCacheKey`, `handleCopCache`) against a mock TiKV that implements TiKV's
// side of the protocol.

/// What the mock TiKV saw in one request: `is_cache_enabled`, `cache_if_match_version`.
type SeenCache = Arc<Mutex<Vec<(bool, u64)>>>;

/// A mock TiKV with a coprocessor cache: the data version of every region is `version`;
/// a request whose `cache_if_match_version` equals it gets `is_cache_hit` and no data,
/// any other request is computed (`describe`) and marked cacheable with that version,
/// taking `process_ms` milliseconds of processing time.
fn caching_tikv(
    version: Arc<AtomicU64>,
    process_ms: u64,
    seen: SeenCache,
    computed: Arc<AtomicUsize>,
) -> impl Fn(&MockStore, &coprocessor::Request, RegionVerID) -> coprocessor::Response + Send + Sync
{
    move |_m, req, region| {
        seen.lock()
            .unwrap()
            .push((req.is_cache_enabled, req.cache_if_match_version));
        let v = version.load(Ordering::SeqCst);
        let exec_details_v2 = Some(kvrpcpb::ExecDetailsV2 {
            time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                process_wall_time_ns: process_ms * 1_000_000,
                ..Default::default()
            }),
            ..Default::default()
        });
        if req.is_cache_enabled && req.cache_if_match_version == v {
            return coprocessor::Response {
                is_cache_hit: true,
                exec_details_v2: exec_details_v2.map(Box::new),
                ..Default::default()
            };
        }
        computed.fetch_add(1, Ordering::SeqCst);
        coprocessor::Response {
            data: describe(req, region),
            can_be_cached: true,
            cache_last_version: v,
            exec_details_v2: exec_details_v2.map(Box::new),
            ..Default::default()
        }
    }
}

fn cache_config(capacity_mb: f64) -> tidb_base::config::TikvCoprocessorCache {
    tidb_base::config::TikvCoprocessorCache {
        capacity_mb,
        admission_max_ranges: 500,
        admission_max_result_mb: 10.0,
        admission_min_process_ms: 5,
    }
}

fn stats_on() -> ClientSendOption {
    ClientSendOption {
        enable_collect_execution_info: true,
        ..Default::default()
    }
}

type CacheStore = tidb_store::copr::store::Store<Shared>;

/// Runs `req` on `store`: (data, copr_cache_hit) of each response.
async fn run_store(
    store: &Arc<CacheStore>,
    req: Request,
    option: &ClientSendOption,
) -> Result<Vec<(String, bool)>, Error> {
    let client = store.get_client();
    let mut it = client
        .build_cop_iterator(req, Variables::default(), option)
        .await?;
    it.open(None);
    let ctx = tidb_kv::Context::background();
    let mut out = Vec::new();
    loop {
        match it.next(&ctx).await {
            Ok(Some(r)) => out.push((
                String::from_utf8(r.get_data().to_vec()).unwrap(),
                r.get_cop_runtime_stats().is_some_and(|s| s.copr_cache_hit),
            )),
            Ok(None) => break,
            Err(e) => {
                it.close().await?;
                return Err(e);
            }
        }
    }
    it.close().await?;
    Ok(out)
}

struct CacheFixture {
    store: Arc<CacheStore>,
    version: Arc<AtomicU64>,
    seen: SeenCache,
    computed: Arc<AtomicUsize>,
}

/// The cache a store gets for `config` (Go's `newCoprCache`).
fn cache_of(config: Option<&tidb_base::config::TikvCoprocessorCache>) -> Option<Arc<CoprCache>> {
    new_copr_cache(config).unwrap().map(Arc::new)
}

fn cache_fixture(
    splits: &[&[u8]],
    config: Option<tidb_base::config::TikvCoprocessorCache>,
    process_ms: u64,
) -> CacheFixture {
    cache_fixture_on(splits, cache_of(config.as_ref()), process_ms)
}

/// A fixture whose store uses `cache` (shared with other stores when cloned).
fn cache_fixture_on(
    splits: &[&[u8]],
    cache: Option<Arc<CoprCache>>,
    process_ms: u64,
) -> CacheFixture {
    let version = Arc::new(AtomicU64::new(7));
    let seen: SeenCache = Arc::new(Mutex::new(Vec::new()));
    let computed = Arc::new(AtomicUsize::new(0));
    let mock = Arc::new(MockStore::new(
        splits,
        caching_tikv(version.clone(), process_ms, seen.clone(), computed.clone()),
    ));
    let store = Arc::new(new_store_with_cache(Arc::new(Shared(mock)), cache, None, 0));
    CacheFixture {
        store,
        version,
        seen,
        computed,
    }
}

fn cacheable(keys: &[&[u8]]) -> Request {
    let mut req = request(keys);
    req.cacheable = true;
    req.keep_order = true;
    req
}

#[tokio::test]
async fn copr_cache_hit_returns_the_cached_data() {
    let f = cache_fixture(&[b"g"], Some(cache_config(1.0)), 10);
    let first = run_store(&f.store, cacheable(&[b"a", b"c", b"h", b"p"]), &stats_on())
        .await
        .unwrap();
    assert_eq!(
        first,
        vec![("1:a-c".to_owned(), false), ("2:h-p".to_owned(), false)]
    );
    assert_eq!(*f.seen.lock().unwrap(), vec![(true, 0), (true, 0)]);

    let second = run_store(&f.store, cacheable(&[b"a", b"c", b"h", b"p"]), &stats_on())
        .await
        .unwrap();
    assert_eq!(
        second,
        vec![("1:a-c".to_owned(), true), ("2:h-p".to_owned(), true)]
    );
    assert_eq!(f.seen.lock().unwrap()[2..], [(true, 7), (true, 7)]);
    // TiKV computed each region once.
    assert_eq!(f.computed.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn copr_cache_is_shared_by_the_stores_given_one_cache() {
    // A3 spec §3.6: one cache per process, shared by every coprocessor store.
    let cache = cache_of(Some(&cache_config(1.0)));
    let a = cache_fixture_on(&[b"g"], cache.clone(), 10);
    let b = cache_fixture_on(&[b"g"], cache.clone(), 10);
    let req = || cacheable(&[b"a", b"c", b"h", b"p"]);
    let got = run_store(&a.store, req(), &stats_on()).await.unwrap();
    assert_eq!(
        got,
        vec![("1:a-c".to_owned(), false), ("2:h-p".to_owned(), false)]
    );
    // The other store hits what the first one cached; its TiKV computes nothing.
    let got = run_store(&b.store, req(), &stats_on()).await.unwrap();
    assert_eq!(
        got,
        vec![("1:a-c".to_owned(), true), ("2:h-p".to_owned(), true)]
    );
    assert_eq!(*b.seen.lock().unwrap(), vec![(true, 7), (true, 7)]);
    assert_eq!(b.computed.load(Ordering::SeqCst), 0);
    assert_eq!(cache.as_ref().unwrap().entry_count(), 2);

    // Closing one store closes the shared cache for both (Go closes its one cache).
    a.store.close();
    let got = run_store(&b.store, req(), &stats_on()).await.unwrap();
    assert_eq!(
        got,
        vec![("1:a-c".to_owned(), false), ("2:h-p".to_owned(), false)]
    );
    assert_eq!(cache.as_ref().unwrap().entry_count(), 0);

    // A store with its own cache does not see them.
    let c = cache_fixture(&[b"g"], Some(cache_config(1.0)), 10);
    let d = cache_fixture(&[b"g"], Some(cache_config(1.0)), 10);
    run_store(&c.store, req(), &stats_on()).await.unwrap();
    let got = run_store(&d.store, req(), &stats_on()).await.unwrap();
    assert!(got.iter().all(|(_, hit)| !hit));
}

#[tokio::test]
async fn copr_cache_new_region_data_version_is_computed_and_cached_again() {
    let f = cache_fixture(&[], Some(cache_config(1.0)), 10);
    let req = || cacheable(&[b"a", b"c"]);
    run_store(&f.store, req(), &stats_on()).await.unwrap();
    // A write bumps the region's data version: TiKV ignores the stale version.
    f.version.store(8, Ordering::SeqCst);
    let got = run_store(&f.store, req(), &stats_on()).await.unwrap();
    assert_eq!(got, vec![("1:a-c".to_owned(), false)]);
    let got = run_store(&f.store, req(), &stats_on()).await.unwrap();
    assert_eq!(got, vec![("1:a-c".to_owned(), true)]);
    assert_eq!(
        *f.seen.lock().unwrap(),
        vec![(true, 0), (true, 7), (true, 8)]
    );
    assert_eq!(f.computed.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn copr_cache_older_read_ts_or_other_region_does_not_send_the_version() {
    let f = cache_fixture(&[], Some(cache_config(1.0)), 10);
    run_store(&f.store, cacheable(&[b"a", b"c"]), &stats_on())
        .await
        .unwrap();
    // The cached value was read at ts 100: a read at ts 99 must not use it.
    let mut older = cacheable(&[b"a", b"c"]);
    older.start_ts = 99;
    let got = run_store(&f.store, older, &stats_on()).await.unwrap();
    assert_eq!(got, vec![("1:a-c".to_owned(), false)]);
    assert_eq!(*f.seen.lock().unwrap(), vec![(true, 0), (true, 0)]);
}

#[tokio::test]
async fn copr_cache_request_admission() {
    // Not cacheable: no cache flag at all.
    let f = cache_fixture(&[], Some(cache_config(1.0)), 10);
    let mut req = cacheable(&[b"a", b"c"]);
    req.cacheable = false;
    run_store(&f.store, req.clone(), &stats_on()).await.unwrap();
    run_store(&f.store, req, &stats_on()).await.unwrap();
    assert_eq!(*f.seen.lock().unwrap(), vec![(false, 0), (false, 0)]);

    // More ranges than admission-max-ranges.
    let mut config = cache_config(1.0);
    config.admission_max_ranges = 1;
    let f = cache_fixture(&[], Some(config), 10);
    let req = cacheable(&[b"a", b"b", b"c", b"d"]);
    run_store(&f.store, req.clone(), &stats_on()).await.unwrap();
    run_store(&f.store, req, &stats_on()).await.unwrap();
    assert_eq!(*f.seen.lock().unwrap(), vec![(false, 0), (false, 0)]);

    // capacity-mb = 0: the cache is off, requests are as without it.
    let f = cache_fixture(&[], Some(cache_config(0.0)), 10);
    run_store(&f.store, cacheable(&[b"a", b"c"]), &stats_on())
        .await
        .unwrap();
    run_store(&f.store, cacheable(&[b"a", b"c"]), &stats_on())
        .await
        .unwrap();
    assert_eq!(*f.seen.lock().unwrap(), vec![(false, 0), (false, 0)]);
}

#[tokio::test]
async fn copr_cache_response_admission() {
    // Processing time under admission-min-process-ms: not cached.
    let f = cache_fixture(&[], Some(cache_config(1.0)), 4);
    run_store(&f.store, cacheable(&[b"a", b"c"]), &stats_on())
        .await
        .unwrap();
    run_store(&f.store, cacheable(&[b"a", b"c"]), &stats_on())
        .await
        .unwrap();
    assert_eq!(*f.seen.lock().unwrap(), vec![(true, 0), (true, 0)]);

    // No execution info collected (`resp.detail == nil`): not cached.
    let f = cache_fixture(&[], Some(cache_config(1.0)), 10);
    let off = ClientSendOption::default();
    run_store(&f.store, cacheable(&[b"a", b"c"]), &off)
        .await
        .unwrap();
    run_store(&f.store, cacheable(&[b"a", b"c"]), &off)
        .await
        .unwrap();
    assert_eq!(*f.seen.lock().unwrap(), vec![(true, 0), (true, 0)]);

    // Empty data: not cached.
    let seen: SeenCache = Arc::new(Mutex::new(Vec::new()));
    let s = seen.clone();
    let mock = Arc::new(MockStore::new(&[], move |_, req, _| {
        s.lock()
            .unwrap()
            .push((req.is_cache_enabled, req.cache_if_match_version));
        coprocessor::Response {
            can_be_cached: true,
            cache_last_version: 7,
            exec_details_v2: Some(Box::new(kvrpcpb::ExecDetailsV2 {
                time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                    process_wall_time_ns: 10_000_000,
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        }
    }));
    let store = Arc::new(new_store_with_cache(
        Arc::new(Shared(mock)),
        cache_of(Some(&cache_config(1.0))),
        None,
        0,
    ));
    run_store(&store, cacheable(&[b"a", b"c"]), &stats_on())
        .await
        .unwrap();
    run_store(&store, cacheable(&[b"a", b"c"]), &stats_on())
        .await
        .unwrap();
    assert_eq!(*seen.lock().unwrap(), vec![(true, 0), (true, 0)]);
}

#[tokio::test]
async fn copr_cache_hit_without_a_cached_value_is_an_error() {
    let mock = Arc::new(MockStore::new(&[], |_, _, _| coprocessor::Response {
        is_cache_hit: true,
        ..Default::default()
    }));
    let store = Arc::new(new_store_with_cache(
        Arc::new(Shared(mock)),
        cache_of(Some(&cache_config(1.0))),
        None,
        0,
    ));
    let err = run_store(&store, cacheable(&[b"a", b"c"]), &stats_on())
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "Internal error: received illegal TiKV response"
    );
}

#[tokio::test]
async fn copr_cache_paging_hit_continues_after_the_cached_range() {
    let version = 7u64;
    let sizes = Arc::new(Mutex::new(Vec::new()));
    let sz = sizes.clone();
    let mock = Arc::new(MockStore::new(&[], move |_m, req, region| {
        sz.lock().unwrap().push(req.paging_size);
        let exec_details_v2 = Some(kvrpcpb::ExecDetailsV2 {
            time_detail_v2: Some(kvrpcpb::TimeDetailV2 {
                process_wall_time_ns: 10_000_000,
                ..Default::default()
            }),
            ..Default::default()
        });
        if req.is_cache_enabled && req.cache_if_match_version == version {
            // TiKV's hit response carries no range: the cached one is used.
            return coprocessor::Response {
                is_cache_hit: true,
                exec_details_v2: exec_details_v2.map(Box::new),
                ..Default::default()
            };
        }
        let first = &req.ranges[0].start;
        coprocessor::Response {
            data: describe(req, region),
            range: Some(coprocessor::KeyRange {
                start: first.clone(),
                end: vec![first[0] + 1],
            }),
            can_be_cached: true,
            cache_last_version: version,
            exec_details_v2: exec_details_v2.map(Box::new),
            ..Default::default()
        }
    }));
    let store = Arc::new(new_store_with_cache(
        Arc::new(Shared(mock)),
        cache_of(Some(&cache_config(1.0))),
        None,
        0,
    ));
    let req = || {
        let mut req = cacheable(&[b"a", b"d"]);
        req.paging.enable = true;
        req.paging.min_paging_size = 128;
        req.paging.max_paging_size = 50000;
        req
    };
    let first = run_store(&store, req(), &stats_on()).await.unwrap();
    let second = run_store(&store, req(), &stats_on()).await.unwrap();
    let data = |v: &[(String, bool)]| v.iter().map(|x| x.0.clone()).collect::<Vec<_>>();
    assert_eq!(data(&first), vec!["1:a-d", "1:b-d", "1:c-d"]);
    assert_eq!(data(&second), data(&first));
    assert!(second.iter().all(|x| x.1));
    assert_eq!(*sizes.lock().unwrap(), vec![128, 256, 512, 128, 256, 512]);
}

#[test]
fn shared_response_data_counts_as_go_pb_resp_data() {
    let data = b"some response bytes".to_vec();
    let in_pb = CopResponse {
        pb_resp: Some(coprocessor::Response {
            data: data.clone(),
            cache_last_version: 7,
            ..Default::default()
        }),
        ..Default::default()
    };
    let shared = CopResponse {
        pb_resp: Some(coprocessor::Response {
            cache_last_version: 7,
            ..Default::default()
        }),
        data: Some(bytes::Bytes::from(data)),
        ..Default::default()
    };
    assert_eq!(shared.get_data(), in_pb.get_data());
    assert_eq!(shared.mem_size(), in_pb.mem_size());
}

#[tokio::test]
async fn copr_backoff_stats_populate_cop_exec_details_and_slow_log() {
    use tidb_execdetails::execdetails::SyncExecDetails;

    // Task 1 hits both a RegionMiss (epoch_not_match) and a TxnLockFast (locked) before succeeding.
    let calls = Arc::new(AtomicU32::new(0));
    let c = calls.clone();
    let mock = Arc::new(MockStore::new(&[], move |m, req, region| {
        match c.fetch_add(1, Ordering::SeqCst) {
            0 => coprocessor::Response {
                region_error: Some(Box::new(errorpb::Error {
                    epoch_not_match: Some(Default::default()),
                    ..Default::default()
                })),
                ..Default::default()
            },
            1 => coprocessor::Response {
                locked: Some(Box::new(kvrpcpb::LockInfo {
                    lock_version: 90,
                    key: b"b".to_vec(),
                    ..Default::default()
                })),
                ..Default::default()
            },
            _ => echo(m, req, region),
        }
    }));

    let store = Arc::new(new_store_with_cache(Arc::new(Shared(mock)), None, None, 0));
    let client = store.get_client();
    let option = ClientSendOption {
        enable_collect_execution_info: true,
        ..Default::default()
    };
    let mut it = client
        .build_cop_iterator(request(&[b"a", b"c"]), Variables::default(), &option)
        .await
        .unwrap();
    it.open(None);
    let ctx = tidb_kv::Context::background();
    let resp = it.next(&ctx).await.unwrap().expect("cop response");
    assert!(it.next(&ctx).await.unwrap().is_none());
    it.close().await.unwrap();

    let detail = resp.detail.expect("CopRuntimeStats populated");
    let d = &detail.cop_exec_details;
    const MS: i64 = 1_000_000;
    assert_eq!(d.backoff_time, 5 * MS);
    assert_eq!(d.backoff_times.get("regionMiss"), Some(&1));
    assert_eq!(d.backoff_times.get("txnLockFast"), Some(&1));
    assert_eq!(d.backoff_sleep.get("regionMiss"), Some(&(2 * MS)));
    assert_eq!(d.backoff_sleep.get("txnLockFast"), Some(&(3 * MS)));

    // Downstream SyncExecDetails -> slow log Backoff_time / Cop_backoff_* and summary AVG/MAX_BACKOFF_TIME.
    let sync = SyncExecDetails::default();
    sync.merge_cop_exec_details(Some(d), 10 * MS);
    let exec_details = sync.get_exec_details();
    assert_eq!(exec_details.backoff_time, 5 * MS);
    assert!(
        exec_details.string().contains("Backoff_time: 0.005"),
        "ExecDetails::string() missing Backoff_time: {}",
        exec_details.string()
    );
    let cop_tasks = sync.cop_tasks_details().expect("cop_tasks_details");
    let tot_times = cop_tasks
        .tot_backoff_times
        .as_ref()
        .expect("tot_backoff_times");
    let tot_time = cop_tasks
        .tot_backoff_time
        .as_ref()
        .expect("tot_backoff_time");
    assert_eq!(tot_times.get("regionMiss"), Some(&1));
    assert_eq!(tot_times.get("txnLockFast"), Some(&1));
    assert_eq!(tot_time.get("regionMiss"), Some(&(2 * MS)));
    assert_eq!(tot_time.get("txnLockFast"), Some(&(3 * MS)));
}

#[tokio::test]
async fn copr_batch_response_consumes_backoff_stats_once() {
    // Two regions on the same store batched together (`store_batch_size = 2`).
    // `send_req_ctx` performs an internal backoff (recording 1 txnLockFast / 3ms on `bo`) before
    // returning primary + batched sub-response; Go's one-shot guard ensures backoff stats are
    // recorded on the primary response only and NOT double-counted on the batched sub-response.
    let mock = MockStore::new(&[b"g"], move |m, req, region| {
        assert_eq!(req.tasks.len(), 1, "expected 1 batched task on same store");
        let mut resp = echo(m, req, region);
        resp.batch_responses = req
            .tasks
            .iter()
            .map(|t| coprocessor::StoreBatchTaskResponse {
                task_id: t.task_id,
                data: format!("batch:{}", t.task_id).into_bytes(),
                ..Default::default()
            })
            .collect();
        resp
    });
    mock.backoff_on_first_send.store(true, Ordering::SeqCst);
    let mock = Arc::new(mock);

    let mut req = Request {
        tp: ReqTypeDAG,
        start_ts: 100,
        concurrency: 3,
        store_batch_size: 2,
        key_ranges: Some(tidb_kv::kv::new_non_paritioned_key_ranges_with_hint(
            build_key_ranges(&[b"a", b"c", b"h", b"z"]),
            Some(vec![1, 1]),
        )),
        ..Default::default()
    };
    req.keep_order = false;
    let store = Arc::new(new_store_with_cache(Arc::new(Shared(mock)), None, None, 0));
    let client = store.get_client();
    let option = ClientSendOption {
        enable_collect_execution_info: true,
        ..Default::default()
    };
    let mut it = client
        .build_cop_iterator(req, Variables::default(), &option)
        .await
        .unwrap();
    it.open(None);
    let ctx = tidb_kv::Context::background();
    let mut details = Vec::new();
    while let Some(resp) = it.next(&ctx).await.unwrap() {
        details.push(resp.detail.expect("CopRuntimeStats"));
    }
    it.close().await.unwrap();

    const MS: i64 = 1_000_000;
    assert_eq!(details.len(), 2, "expected primary + 1 batched response");
    assert_eq!(details[0].cop_exec_details.backoff_time, 3 * MS);
    assert_eq!(
        details[0].cop_exec_details.backoff_times.get("txnLockFast"),
        Some(&1)
    );
    assert_eq!(details[1].cop_exec_details.callee_address, "store1");
    assert_eq!(details[1].cop_exec_details.backoff_time, 0);
    assert!(details[1].cop_exec_details.backoff_times.is_empty());
}

#[tokio::test]
async fn copr_unconsumed_backoff_stats_collected_on_send_error() {
    // First attempt returns a region error (recording 1 regionMiss backoff); second attempt
    // fails in SendReqCtx -> collect_unconsumed_cop_runtime_stats must retain the backoff stats.
    let mut mock = MockStore::new(&[], move |_, _, _| coprocessor::Response {
        region_error: Some(Box::new(errorpb::Error {
            epoch_not_match: Some(Default::default()),
            ..Default::default()
        })),
        ..Default::default()
    });
    mock.fail_send_after = Some(2);
    let mock = Arc::new(mock);

    let store = Arc::new(new_store_with_cache(Arc::new(Shared(mock)), None, None, 0));
    let client = store.get_client();
    let option = ClientSendOption {
        enable_collect_execution_info: true,
        ..Default::default()
    };
    let mut it = client
        .build_cop_iterator(request(&[b"a", b"c"]), Variables::default(), &option)
        .await
        .unwrap();
    it.open(None);
    let ctx = tidb_kv::Context::background();
    let err = it.next(&ctx).await.unwrap_err();
    assert!(err.to_string().contains("injected send error"), "{err}");
    it.close().await.unwrap();

    const MS: i64 = 1_000_000;
    let unconsumed = it.collect_unconsumed_cop_runtime_stats();
    assert_eq!(unconsumed.len(), 1, "unconsumed={unconsumed:?}");
    let d = &unconsumed[0].cop_exec_details;
    assert_eq!(d.backoff_time, 2 * MS);
    assert_eq!(d.backoff_times.get("regionMiss"), Some(&1));
    assert_eq!(d.backoff_sleep.get("regionMiss"), Some(&(2 * MS)));
}

struct StaticTiDBServers(Vec<tidb_kv::TiDBServerEndpoint>);

impl tidb_kv::ServerInfoProvider for StaticTiDBServers {
    fn get_all_server_info(&self) -> tidb_kv::kv::KvFuture<'_, Vec<tidb_kv::TiDBServerEndpoint>> {
        let servers = self.0.clone();
        Box::pin(async move { Ok(servers) })
    }
}

#[tokio::test]
async fn csd8a_tidb_cop_fanout_ddl_owner_and_send_err_warnings() {
    use protobuf::Message;
    use tidb_base::kv::TiDB;

    let servers = Arc::new(StaticTiDBServers(vec![
        tidb_kv::TiDBServerEndpoint {
            ddl_id: "node-a".into(),
            ip: "10.0.0.1".into(),
            status_port: 10080,
            server_id: 11,
        },
        tidb_kv::TiDBServerEndpoint {
            ddl_id: "node-b".into(),
            ip: "10.0.0.2".into(),
            status_port: 10081,
            server_id: 22,
        },
        tidb_kv::TiDBServerEndpoint {
            ddl_id: "node-c".into(),
            ip: "10.0.0.3".into(),
            status_port: 10082,
            server_id: 33,
        },
    ]));

    // 1. Fanout (`tidb_server_id == 0`): one healthy node returns data, one times out (9002),
    //    one fails with connection refused (1105). Surviving data and both warnings must be
    //    returned without aborting the query.
    let mut mock = MockStore::new(&[], |_, _, _| coprocessor::Response::default());
    mock.tidb_hook = Some(Box::new(|_req, addr| match addr {
        "10.0.0.1:10080" => {
            let mut sel = tipb::SelectResponse::default();
            let mut chunk = tipb::Chunk::default();
            chunk.set_rows_data(b"ok-from-node-a".to_vec());
            sel.mut_chunks().push(chunk);
            Ok(coprocessor::Response {
                data: sel.write_to_bytes().unwrap(),
                ..Default::default()
            })
        }
        "10.0.0.2:10081" => Err(tidb_store::driver::error::ErrTiKVServerTimeout
            .fast_gen_by_args(tidb_base::go_args!["deadline exceeded"])),
        "10.0.0.3:10082" => Err(Error::plain(
            "[10.0.0.3:10082](1) gRPC error: transport error: tcp connect error: connection refused",
        )),
        other => panic!("unexpected TiDB addr: {other}"),
    }));
    let mock = Arc::new(mock);
    let store =
        Arc::new(
            new_store_with_cache(Arc::new(Shared(Arc::clone(&mock))), None, None, 0)
                .with_server_info_provider(
                    Arc::clone(&servers) as Arc<dyn tidb_kv::ServerInfoProvider>
                ),
        );
    let client = store.get_client();
    let mut req = request(&[b"a", b"z"]);
    req.store_type = TiDB;
    req.tidb_server_id = 0;
    let mut it = client
        .build_cop_iterator(req, Variables::default(), &ClientSendOption::default())
        .await
        .unwrap();
    it.open(None);
    let ctx = tidb_kv::Context::background();
    let mut payloads = Vec::new();
    let mut warnings = Vec::new();
    while let Some(resp) = it.next(&ctx).await.unwrap() {
        assert!(resp.err.is_none(), "unexpected resp.err: {:?}", resp.err);
        let data = resp.pb_resp.unwrap().data;
        let sel: tipb::SelectResponse = protobuf::parse_from_bytes(&data).unwrap();
        for c in sel.get_chunks() {
            payloads.push(c.get_rows_data().to_vec());
        }
        for w in sel.get_warnings() {
            warnings.push((w.get_code(), w.get_msg().to_owned()));
        }
    }
    it.close().await.unwrap();
    assert_eq!(payloads, vec![b"ok-from-node-a".to_vec()]);
    warnings.sort_by_key(|(code, _)| *code);
    assert_eq!(warnings.len(), 2, "warnings={warnings:?}");
    assert_eq!(warnings[0].0, tidb_base::errno::ErrUnknown as i32);
    assert!(
        warnings[0].1.starts_with("[10.0.0.3:10082](1) ")
            && warnings[0].1.contains("connection refused"),
        "w={:?}",
        warnings[0]
    );
    assert_eq!(warnings[1].0, tidb_base::errno::ErrTiKVServerTimeout as i32);
    assert_eq!(
        warnings[1].1,
        "TiDB server timeout, address is 10.0.0.2:10081"
    );

    // 2. DDLOwner targeting (`tidb_server_id == 22`): only `10.0.0.2:10081` is contacted.
    mock.tidb_addrs.lock().unwrap().clear();
    let mut ddl_req = request(&[b"a", b"z"]);
    ddl_req.store_type = TiDB;
    ddl_req.tidb_server_id = 22;
    let mut it2 = client
        .build_cop_iterator(ddl_req, Variables::default(), &ClientSendOption::default())
        .await
        .unwrap();
    it2.open(None);
    let mut saw_timeout = false;
    while let Some(resp) = it2.next(&ctx).await.unwrap() {
        let sel: tipb::SelectResponse =
            protobuf::parse_from_bytes(&resp.pb_resp.unwrap().data).unwrap();
        if sel
            .get_warnings()
            .iter()
            .any(|w| w.get_code() == tidb_base::errno::ErrTiKVServerTimeout as i32)
        {
            saw_timeout = true;
        }
    }
    it2.close().await.unwrap();
    assert!(saw_timeout);
    assert_eq!(
        *mock.tidb_addrs.lock().unwrap(),
        vec!["10.0.0.2:10081".to_owned()]
    );

    // 3. Region error from a TiDB server returns resp.err directly without region-miss backoff.
    let mut mock_err = MockStore::new(&[], |_, _, _| coprocessor::Response::default());
    mock_err.tidb_hook = Some(Box::new(|_, _| {
        Ok(coprocessor::Response {
            region_error: Some(Box::new(errorpb::Error {
                message: "tidb region err".into(),
                ..Default::default()
            })),
            ..Default::default()
        })
    }));
    let mock_err = Arc::new(mock_err);
    let store_err = Arc::new(
        new_store_with_cache(Arc::new(Shared(Arc::clone(&mock_err))), None, None, 0)
            .with_server_info_provider(servers as Arc<dyn tidb_kv::ServerInfoProvider>),
    );
    let mut req_err = request(&[b"a", b"z"]);
    req_err.store_type = TiDB;
    req_err.tidb_server_id = 11;
    let mut it3 = store_err
        .get_client()
        .build_cop_iterator(req_err, Variables::default(), &ClientSendOption::default())
        .await
        .unwrap();
    it3.open(None);
    let err3 = it3.next(&ctx).await.unwrap_err();
    assert!(err3.to_string().contains("tidb region err"), "{err3}");
    assert_eq!(mock_err.region_miss_backoffs.load(Ordering::SeqCst), 0);
    it3.close().await.unwrap();
}

/// Up to four small tasks run in the task that calls `next`, with the concurrency they have in Go.
/// More of them, or a large one, get tasks of their own.
#[tokio::test]
async fn a_few_small_tasks_are_sent_from_the_callers_task() {
    let splits: [&[u8]; 4] = [b"b", b"c", b"d", b"e"];
    for (keys, hint, at_home) in [
        (2, 1, true),
        (4, 1, true),
        (5, 1, false),
        (2, 100_000, false),
    ] {
        for keep_order in [false, true] {
            let senders = Arc::new(Mutex::new(Vec::new()));
            let mut mock = MockStore::new(&splits, {
                let senders = senders.clone();
                move |m, req, region| {
                    senders.lock().unwrap().push(tokio::task::id());
                    echo(m, req, region)
                }
            });
            mock.send_delay = Some(Duration::from_millis(20));
            let mock = Arc::new(mock);
            let ranges = (0..keys)
                .flat_map(|i| [vec![b'a' + i, b'1'], vec![b'a' + i, b'2']])
                .collect::<Vec<_>>();
            let ranges: Vec<&[u8]> = ranges.iter().map(Vec::as_slice).collect();
            let req = Request {
                key_ranges: Some(new_non_paritioned_key_ranges_with_hint(
                    build_key_ranges(&ranges),
                    Some(vec![hint; keys as usize]),
                )),
                concurrency: 15,
                keep_order,
                ..request(&[])
            };
            let (me, got) = tokio::spawn({
                let mock = mock.clone();
                async move { (tokio::task::id(), run(mock, req).await.unwrap()) }
            })
            .await
            .unwrap();
            let senders = senders.lock().unwrap();
            assert_eq!((got.len(), senders.len()), (keys as usize, keys as usize));
            assert!(
                senders.iter().all(|id| (*id == me) == at_home),
                "{keys} tasks of {hint} rows"
            );
            if keys == 4 {
                // Go's extra concurrency for four small tasks.
                assert_eq!(mock.max_in_flight.load(Ordering::SeqCst), 2);
            }
        }
    }
}
