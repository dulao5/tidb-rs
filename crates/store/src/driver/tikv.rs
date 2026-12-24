//! The client-go surface `pkg/store/driver` calls for point reads and streaming range scans
//! (`tikv.KVStore`, `txnsnapshot.KVSnapshot`, `txnsnapshot.Scanner`), over the client-rust fork.
//!
//! client-go is replaced by client-rust (L3, ADR 0008) and is not ported function by
//! function; this module is the boundary, as `copr::tikv` is for the coprocessor client. The
//! snapshot keeps client-go's options (`SetXxx`) and reads through [`tikv_client::Snapshot`]
//! at its timestamp so lock hints stay attached to `start_ts` (N11 §4.5).
//!
//! Forwarding and boundary semantics:
//!
//! - `priority`, `request_source`, `not_fill_cache`, `task_id`, `sample_step`,
//!   `scan_batch_size`, `resource_group_tag`, `resource_group_tagger`, `resource_group_name`,
//!   `replica_read`, and `match_store_labels` are forwarded onto `TransactionOptions` /
//!   `ScanOptions`; when `resource_group_tag` is empty and `resource_group_tagger` is set, the
//!   tag is encoded from the request's first key (matching client-go `txnsnapshot/snapshot.go:811`);
//!   `read_timeout` (`tikv_client_read_timeout`) is forwarded onto `TransactionOptions` for
//!   `Get`/`BatchGet` so `client-rust` performs immediate follower failover on short read timeout
//!   expiration (matching client-go `scan.go:265`, `ScanRequest` never puts `read_timeout` on
//!   wire `max_execution_duration_ms`);
//! - `is_staleness` (`SetIsStalenessReadOnly`) makes `Get`/`BatchGet` stale reads
//!   (client-rust `TransactionOptions::stale_read`: client-go's replica selector in stale-read
//!   mode); scans stay plain reads, as client-go's `Scanner`;
//! - `learner` replica read (omitted by `client-rust`), `read_replica_scope`, and
//!   `load_based_replica_read_threshold` are not implemented (`Learner` fails with 1235, except
//!   for a stale `Get`/`BatchGet`, which client-go sends as a Mixed read whatever the setting);
//! - the RC-check-TS isolation level is refused explicitly at read time (`RCCheckTS`), never
//!   silently downgraded to SI;
//! - `WithReturnCommitTS` fails as client-go fails when no commit TS is returned;
//! - GC safe-point visibility (`SafePointCache::check_visibility`) is enforced on `Get`,
//!   `BatchGet`, and every scan page RPC response (including empty pages);
//! - local per-attempt `tokio::time::timeout` (`TiKVClientReadTimeout`) applies ONLY to
//!   internal/control-plane reads (`RequestSourceInternal == true`, keeping `#591` bounded
//!   retries); user-session `Get`/`BatchGet`/`Scan` rely on `client-rust`'s wire deadline +
//!   follower failover instead of aborting the read prematurely before failover completes;
//! - reads on one snapshot serialize on `inner` (scanners take an owned `KVScanner` and drop the
//!   mutex before async RPCs); `u64::MAX` snapshots rebuild on every read without caching.

// client-go identifiers for the constants (M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use tidb_execdetails::clientgo::{
    AtomicExecDetails, AtomicRUDetails, RPCRuntimeStats, RegionRequestRuntimeStats,
    RequestErrorStats, ScanDetail, SnapshotRuntimeStats, TimeDetail,
};

use tidb_base::Error;
use tidb_kv::context::RequestSource;
use tidb_kv::copr::ResourceGroupTagBuilder;
use tidb_kv::kv::{BatchGetOption, GetOption, KvFuture, Oracle, TsFuture, ValueEntry};
use tidb_kv::{Context, Key};
use tidb_metrics::TxnCmd;
use tidb_runtime::KillCancel;
use tikv_client::proto::{kvrpcpb, metapb};
use tikv_client::{
    Backoff, BoundRange, KVScanner, PageStatus, RetryOptions, ScanOptions, Timestamp, TimestampExt,
    TransactionClient, TransactionOptions,
};

use super::error::{TiKVError, store_signal_to_error, store_signal_to_error_for_cancel};
use super::safepoint::SafePointCache;
use crate::copr::tikv::Variables;

static EMPTY_KEY: Key = Key(Vec::new());

/// client-go `txnsnapshot.getMaxBackoff` / `batchGetMaxBackoff` (ms).
const getMaxBackoff: i64 = 20_000;

/// client-go `txnsnapshot.IsoLevel`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum IsoLevel {
    #[default]
    SI,
    RC,
    RCCheckTS,
}

/// client-go `txnutil.Priority`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Priority {
    #[default]
    Normal,
    Low,
    High,
}

/// client-go `kv.ReplicaReadType` (`client-go/kv/store_vars.go:58-70`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum StoreReplicaReadType {
    #[default]
    Leader = 0,
    Follower = 1,
    Mixed = 2,
    Learner = 3,
    PreferLeader = 4,
}

impl StoreReplicaReadType {
    // glue: canonical string name for R44 error messages
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Leader => "leader",
            Self::Follower => "follower",
            Self::Mixed => "leader-and-follower",
            Self::Learner => "learner",
            Self::PreferLeader => "prefer-leader",
        }
    }
}

/// client-go `tikv.KVStore`: the client-rust transaction client.
pub struct KVStore {
    client: Arc<TransactionClient>,
    safe_point: Arc<SafePointCache>,
}

impl KVStore {
    /// Constructs the store with a standalone [`SafePointCache`] that is not refreshed
    /// automatically (reads fail with `9001` after 99 s unless updated; production callers
    /// should use [`Self::new_with_safe_point`]).
    // glue: constructs the boundary over a client-rust TransactionClient
    pub fn new(client: Arc<TransactionClient>) -> Arc<KVStore> {
        Self::new_with_safe_point(client, Arc::new(SafePointCache::new()))
    }

    /// Constructs the store sharing an externally managed [`SafePointCache`].
    // glue: constructs the boundary with a shared safe point cache
    pub fn new_with_safe_point(
        client: Arc<TransactionClient>,
        safe_point: Arc<SafePointCache>,
    ) -> Arc<KVStore> {
        super::register_store_limit_client(&client);
        Arc::new(KVStore { client, safe_point })
    }

    /// The client-rust client.
    // glue: accessor
    pub fn client(&self) -> &Arc<TransactionClient> {
        &self.client
    }

    /// The shared GC safe point cache.
    // glue: accessor
    pub fn safe_point_cache(&self) -> &Arc<SafePointCache> {
        &self.safe_point
    }

    /// `KVStore.CheckVisibility(startTS)`: rejects snapshots below the cached GC safe point
    /// (`ErrGCTooEarly`) or when the cache is stale (`ErrPDServerTimeout`).
    // go-l3: ADR-0008 client-go tikv KVStore.CheckVisibility
    pub fn check_visibility(&self, start_ts: u64) -> Result<(), TiKVError> {
        self.safe_point
            .check_visibility(start_ts)
            .map_err(TiKVError::Plain)
    }

    /// `KVStore.GetSnapshot(ts)`: a snapshot reading at `ts` (`txnsnapshot.NewTiKVSnapshot`).
    // go-l3: ADR-0008 client-go tikv KVStore.GetSnapshot
    pub fn get_snapshot(self: &Arc<Self>, ts: u64) -> Arc<KVSnapshot> {
        // Sanity check for snapshot version.
        check_snapshot_ts(ts);
        Arc::new(KVSnapshot {
            store: self.clone(),
            opts: parking_lot::Mutex::new(SnapshotOptions {
                version: ts,
                ..SnapshotOptions::default()
            }),
            inner: tokio::sync::Mutex::new(None),
        })
    }

    /// `KVStore.CurrentTimestamp(txnScope)`: a TSO from PD. Local transaction scopes are
    /// deprecated in Go and not in client-rust: every scope reads the global TSO.
    // go-l3: ADR-0008 client-go tikv KVStore.CurrentTimestamp
    pub async fn current_timestamp(&self, _txn_scope: &str) -> Result<u64, TiKVError> {
        Ok(self.client.current_timestamp().await?.version())
    }

    /// `KVStore.Begin(opts...)`: a transaction at the given start ts, or at a new TSO
    /// (client-go retries the TSO with `TsoMaxBackoff`; client-rust's PD client retries its
    /// TSO stream itself). The global scope is the default.
    // go-l3: ADR-0008 client-go tikv KVStore.Begin
    pub async fn begin(self: &Arc<Self>, mut options: TxnOptions) -> Result<KVTxn, TiKVError> {
        if options.txn_scope.is_empty() {
            options.txn_scope = GlobalTxnScope.to_owned();
        }
        let start_ts = match options.start_ts {
            Some(ts) => ts,
            None => self.current_timestamp(&options.txn_scope).await?,
        };
        let snapshot = self.get_snapshot(start_ts);
        Ok(new_tikv_txn(snapshot, start_ts, &options))
    }

    /// `KVStore.GetOracle()`: the PD oracle (the TSO client of the store).
    // go-l3: ADR-0008 client-go tikv KVStore.GetOracle
    pub fn get_oracle(self: &Arc<Self>) -> PdOracle {
        PdOracle {
            store: self.clone(),
        }
    }

    /// Cluster ID captured during the PD handshake (0 extra RPCs).
    // go-l3: ADR-0008 client-go tikv KVStore.ClusterID / PD cluster ID
    pub fn cluster_id(&self) -> u64 {
        self.client.cluster_id()
    }

    /// Cached minimum safe TS for `txn_scope` (`CR-PR3` `SafeTsCache`).
    // go-l3: ADR-0008 client-go tikv KVStore.GetMinSafeTS
    pub fn get_min_safe_ts(&self, txn_scope: &str) -> u64 {
        self.client.get_min_safe_ts(txn_scope)
    }

    /// Refreshes per-store `safe_ts` values once (`StoreSafeTS`).
    // go-l3: ADR-0008 client-go tikv KVStore.updateSafeTS
    pub async fn update_safe_ts(&self) -> Result<(), TiKVError> {
        self.client.update_safe_ts().await.map_err(TiKVError::from)
    }

    /// Enables or disables periodic background `SafeTsCache` refreshing.
    // go-l3: ADR-0008 client-go SafeTsCache background refresh control
    pub fn set_safe_ts_refresh_enabled(&self, enabled: bool) {
        self.client.set_safe_ts_refresh_enabled(enabled);
    }

    /// Enables or disables periodic background `LowResolutionTs` refreshing.
    // go-l3: ADR-0008 client-go LowResolutionTs background refresh control
    pub fn set_low_resolution_ts_refresh_enabled(&self, enabled: bool) {
        self.client.set_low_resolution_ts_refresh_enabled(enabled);
    }
}

/// client-go `oracle.GlobalTxnScope`.
pub const GlobalTxnScope: &str = "global";

/// client-go `transaction.TxnOptions` (the options `tikv.WithStartTS` / `WithTxnScope` set;
/// the pipelined MemDB is the write path).
#[derive(Clone, Debug, Default)]
pub struct TxnOptions {
    pub txn_scope: String,
    pub start_ts: Option<u64>,
}

/// client-go `oracles.pdOracle` as `KVStore.GetOracle()` returns it.
#[derive(Clone)]
pub struct PdOracle {
    store: Arc<KVStore>,
}

impl PdOracle {
    /// `GetTimestamp(ctx, &oracle.Option{TxnScope})`: a TSO from PD.
    // go-l3: ADR-0008 client-go oracle/oracles pdOracle.GetTimestamp
    pub async fn get_timestamp(&self, txn_scope: &str) -> Result<u64, TiKVError> {
        self.store.current_timestamp(txn_scope).await
    }

    /// `GetTimestampAsync(ctx, &oracle.Option{TxnScope})`: an async TSO from PD without emitting
    /// the synchronous `"get timestamp too slow"` warning (matching client-go
    /// `pdOracle.GetTimestampAsync`, where slow-TSO warnings are emitted only by `GetTimestamp`).
    // go-l3: ADR-0008 client-go oracle/oracles pdOracle.GetTimestampAsync
    pub async fn get_timestamp_async(&self, _txn_scope: &str) -> Result<u64, TiKVError> {
        Ok(self.store.client.current_timestamp_async().await?.version())
    }

    /// `GetLowResolutionTimestamp`: returns the cached low-resolution TSO (populated by recent
    /// TSO fetches or opt-in background refresh), refreshing once if empty or older than 2 s.
    /// Non-global `txn_scope` is rejected like Go (`pd.go:580`).
    // go-l3: ADR-0008 client-go oracle/oracles pdOracle.GetLowResolutionTimestamp
    pub async fn get_low_resolution_timestamp(&self, txn_scope: &str) -> Result<u64, TiKVError> {
        if !txn_scope.is_empty() && txn_scope != GlobalTxnScope {
            return Err(TiKVError::Plain(Error::plain(format!(
                "get low resolution timestamp fail, invalid txnScope = {txn_scope}"
            ))));
        }
        Ok(self
            .store
            .client
            .low_resolution_ts_or_refresh()
            .await?
            .version())
    }

    /// `SetLowResolutionTimestampUpdateInterval`: updates the periodic refresh interval on
    /// `LowResolutionTs` (`10ms..=60_000ms`), logging when the effective interval changes
    /// (`client-go/oracle/oracles/pd.go:567`).
    // go-l3: ADR-0008 client-go oracle/oracles pdOracle.SetLowResolutionTimestampUpdateInterval
    pub fn set_low_resolution_timestamp_update_interval(
        &self,
        interval: Duration,
    ) -> Result<(), TiKVError> {
        let previous = self.store.client.low_resolution_ts_update_interval();
        self.store
            .client
            .set_low_resolution_ts_update_interval(interval)?;
        let new_interval = self.store.client.low_resolution_ts_update_interval();
        if new_interval != previous {
            tidb_base::log_info!(
                "updated low resolution ts update interval",
                "previous" => previous,
                "new" => new_interval,
                "prevAdaptiveUpdateInterval" => previous,
                "adaptiveUpdateIntervalUpdated" => true,
            );
        }
        Ok(())
    }

    /// `GetStaleTimestamp(ctx, txnScope, prevSecond)`: a ts `prev_second` seconds before the
    /// last TSO this client fetched, moved forward by the monotonic time since it arrived
    /// (`client-go/oracle/oracles/pd.go:599-632`; client-rust `stale_ts`, no PD request). With
    /// no TSO fetched yet, client-go fetches one (to set the last ts) and still returns the
    /// error; the statement's caller (`getStmtTimestamp`) logs it and uses the local clock.
    // go-l3: ADR-0008 client-go oracle/oracles pdOracle.GetStaleTimestamp
    pub fn get_stale_timestamp(&self, txn_scope: &str, prev_second: u64) -> Result<u64, Error> {
        let cached = self
            .store
            .client
            .last_low_resolution_ts()
            .map(|_| self.store.client.stale_ts(prev_second));
        let oracle = self.clone();
        let scope = txn_scope.to_owned();
        stale_timestamp_from_last_ts(cached, txn_scope, move || {
            if let Ok(rt) = tokio::runtime::Handle::try_current() {
                rt.spawn(async move {
                    let _ = oracle.get_timestamp(&scope).await;
                });
            }
        })
    }

    /// `GetExternalTimestamp`: the cluster's external timestamp read from the PD leader
    /// (`client-go/oracle/oracles/pd.go:638-640` forwards to the PD client). PD answers `0`
    /// when none was set.
    // go-l3: ADR-0008 client-go oracle/oracles pdOracle.GetExternalTimestamp
    pub async fn get_external_timestamp(&self) -> Result<u64, TiKVError> {
        Ok(self.store.client.get_external_timestamp().await?)
    }

    /// `ValidateReadTS`: verifies `read_ts` does not exceed PD's latest allocated TSO
    /// (`client-go/oracle/oracles/pd.go:667-714`), preserving `ErrFutureTSRead` /
    /// `ErrLatestStaleRead` / out-of-range error strings verbatim.
    // go-l3: ADR-0008 client-go oracle/oracles pdOracle.ValidateReadTS
    pub async fn validate_read_ts(
        &self,
        ctx: &Context,
        read_ts: u64,
        is_stale_read: bool,
        _txn_scope: &str,
    ) -> Result<(), Error> {
        if read_ts >= i64::MAX as u64 && read_ts < u64::MAX {
            return Err(Error::plain(format!(
                "MaxInt64 <= readTS < MaxUint64, readTS={read_ts}"
            )));
        }
        if !ctx.validate_read_ts_for_tidb_snapshot() && !is_stale_read {
            return Ok(());
        }
        super::run_with_exec_details(
            ctx.exec_details(),
            self.store.client.validate_read_ts(read_ts, is_stale_read),
        )
        .await
        .map_err(|e| Error::plain(e.to_string()))
    }
}

impl Oracle for PdOracle {
    // glue: dispatch (client-go pdOracle.GetTimestampAsync)
    fn get_timestamp_async(&self, txn_scope: &str) -> TsFuture {
        let oracle = self.clone();
        let scope = txn_scope.to_owned();
        Box::pin(async move {
            oracle
                .get_timestamp_async(&scope)
                .await
                .map_err(super::error::to_tidb_err)
        })
    }

    // glue: dispatch (client-go pdOracle.GetTimestampAsync with Context ExecDetails)
    fn get_timestamp_async_with_ctx(&self, ctx: &Context, txn_scope: &str) -> TsFuture {
        let oracle = self.clone();
        let scope = txn_scope.to_owned();
        let exec_details = ctx.exec_details().cloned();
        Box::pin(async move {
            super::run_with_exec_details(exec_details.as_ref(), oracle.get_timestamp_async(&scope))
                .await
                .map_err(super::error::to_tidb_err)
        })
    }

    // glue: dispatch (client-go pdOracle.GetLowResolutionTimestampAsync)
    fn get_low_resolution_timestamp_async(&self, txn_scope: &str) -> TsFuture {
        let oracle = self.clone();
        let scope = txn_scope.to_owned();
        Box::pin(async move {
            oracle
                .get_low_resolution_timestamp(&scope)
                .await
                .map_err(super::error::to_tidb_err)
        })
    }

    // glue: dispatch (client-go pdOracle.SetLowResolutionTimestampUpdateInterval)
    fn set_low_resolution_timestamp_update_interval(
        &self,
        interval: Duration,
    ) -> Result<(), Error> {
        PdOracle::set_low_resolution_timestamp_update_interval(self, interval)
            .map_err(super::error::to_tidb_err)
    }

    // glue: dispatch (client-go pdOracle.GetExternalTimestamp)
    fn get_external_timestamp(&self) -> TsFuture {
        let oracle = self.clone();
        Box::pin(async move {
            oracle
                .get_external_timestamp()
                .await
                .map_err(super::error::external_timestamp_err)
        })
    }

    // glue: dispatch (client-go pdOracle.GetStaleTimestamp)
    fn get_stale_timestamp(&self, txn_scope: &str, prev_second: u64) -> Result<u64, Error> {
        PdOracle::get_stale_timestamp(self, txn_scope, prev_second)
    }

    // glue: dispatch (client-go pdOracle.ValidateReadTS)
    fn validate_read_ts<'a>(
        &'a self,
        ctx: &'a Context,
        read_ts: u64,
        is_stale_read: bool,
        txn_scope: &'a str,
    ) -> KvFuture<'a, ()> {
        Box::pin(async move {
            PdOracle::validate_read_ts(self, ctx, read_ts, is_stale_read, txn_scope).await
        })
    }
}

/// The body of `pdOracle.GetStaleTimestamp` over client-rust's last TSO: `cached` is
/// client-rust's `stale_ts` when a TSO was fetched before (it completes without a PD request
/// then), `None` otherwise. Go fetches a TSO synchronously when `getStaleTimestamp` failed for
/// another reason than `invalid prevSecond` and returns the original error (or the fetch's);
/// the statement time this feeds is computed synchronously, so here the fetch runs in the
/// background (`fetch_tso`) and the original error is returned. Only the error logged by
/// `getStmtTimestamp` can differ (the fetch's error instead of "no last ts").
// glue: testable body of PdOracle::get_stale_timestamp (client-go pdOracle.GetStaleTimestamp; the TSO fetch on a miss is not awaited)
fn stale_timestamp_from_last_ts<F>(
    cached: Option<F>,
    txn_scope: &str,
    fetch_tso: impl FnOnce(),
) -> Result<u64, Error>
where
    F: std::future::Future<Output = tikv_client::Result<u64>>,
{
    use futures::FutureExt;
    let err = match cached.map(FutureExt::now_or_never) {
        Some(Some(Ok(ts))) => return Ok(ts),
        Some(Some(Err(err))) => Error::plain(err.to_string()),
        // `getStaleTimestamp` without a last ts (`pd.go:600-603`); a cached `stale_ts` that
        // does not complete at once would wait for PD, which Go's `getStaleTimestamp` never does.
        Some(None) | None => tidb_base::errors::errorf(
            "get stale timestamp fail, txnScope: %s",
            &[tidb_base::gofmt::Arg::from(txn_scope.to_owned())],
        ),
    };
    if !err.to_string().starts_with("invalid prevSecond") {
        // If any error happened, we will try to fetch tso and set it as last ts.
        fetch_tso();
    }
    Err(err)
}

/// client-go `transaction.NewTiKVTxn`: a transaction over `snapshot` at `start_ts`. Its
/// MemDB stays empty: tidb-rs runs no writes (the read-only node, constitution §4.3), so the
/// union store, the committer and the write options are not kept (D07.1 part 2 when writes
/// come). `IsReadOnly`, `Len` and `Size` read that empty buffer.
// go-l3: ADR-0008 client-go txnkv/transaction NewTiKVTxn
pub fn new_tikv_txn(snapshot: Arc<KVSnapshot>, start_ts: u64, options: &TxnOptions) -> KVTxn {
    KVTxn {
        snapshot,
        start_ts,
        valid: true,
        scope: options.txn_scope.clone(),
        causal_consistency: false,
        is_pessimistic: false,
    }
}

/// client-go `transaction.KVTxn` without a MemDB (see [`new_tikv_txn`]). The options only
/// the committer reads (priority, resource group tag and name, async commit, 1PC, txn
/// source, session id, ...) are not kept: there is no commit of a write; the ones the
/// snapshot reads are passed to it as client-go does.
pub struct KVTxn {
    snapshot: Arc<KVSnapshot>,
    start_ts: u64,
    valid: bool,
    scope: String,
    causal_consistency: bool,
    is_pessimistic: bool,
}

#[allow(clippy::len_without_is_empty)] // client-go has Len and no IsEmpty
impl KVTxn {
    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.GetSnapshot
    pub fn get_snapshot(&self) -> &Arc<KVSnapshot> {
        &self.snapshot
    }

    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.String
    pub fn string(&self) -> String {
        format!("{}", self.start_ts())
    }

    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.StartTS
    pub fn start_ts(&self) -> u64 {
        self.start_ts
    }

    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.Valid
    pub fn valid(&self) -> bool {
        self.valid
    }

    /// The MemDB is empty (see [`new_tikv_txn`]).
    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.Len
    pub fn len(&self) -> isize {
        0
    }

    /// The MemDB is empty (see [`new_tikv_txn`]).
    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.Size
    pub fn size(&self) -> isize {
        0
    }

    /// The MemDB is never dirty and there is no aggressive locking (see [`new_tikv_txn`]).
    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.IsReadOnly
    pub fn is_read_only(&self) -> bool {
        true
    }

    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.IsPessimistic
    pub fn is_pessimistic(&self) -> bool {
        self.is_pessimistic
    }

    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.SetPessimistic
    pub fn set_pessimistic(&mut self, b: bool) {
        self.is_pessimistic = b;
    }

    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.SetPriority
    pub fn set_priority(&mut self, pri: Priority) {
        self.snapshot.set_priority(pri);
    }

    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.SetResourceGroupTag
    pub fn set_resource_group_tag(&mut self, tag: Vec<u8>) {
        self.snapshot.set_resource_group_tag(tag);
    }

    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.SetResourceGroupTagger
    pub fn set_resource_group_tagger(&mut self, tagger: Option<Arc<ResourceGroupTagBuilder>>) {
        self.snapshot.set_resource_group_tagger(tagger);
    }

    /// Binds an RPC target observer on this transaction's read snapshot.
    /// (This read-only node sends no Commit/Rollback/LockKeys mutation RPCs.)
    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.SetRPCInterceptor
    pub fn set_rpc_interceptor(
        &mut self,
        interceptor: Option<Arc<dyn tidb_kv::option::KvExecCounterHook>>,
    ) {
        self.snapshot.set_rpc_interceptor(interceptor);
    }

    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.SetResourceGroupName
    pub fn set_resource_group_name(&mut self, name: String) {
        self.snapshot.set_resource_group_name(name);
    }

    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.SetCausalConsistency
    pub fn set_causal_consistency(&mut self, b: bool) {
        self.causal_consistency = b;
    }

    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.IsCasualConsistency
    pub fn is_casual_consistency(&self) -> bool {
        self.causal_consistency
    }

    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.SetScope
    pub fn set_scope(&mut self, scope: String) {
        self.scope = scope;
    }

    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.GetScope
    pub fn get_scope(&self) -> &String {
        &self.scope
    }

    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.SetRequestSourceInternal
    pub fn set_request_source_internal(&mut self, internal: bool) {
        self.snapshot.set_request_source_internal(internal);
    }

    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.SetRequestSourceType
    pub fn set_request_source_type(&mut self, tp: String) {
        self.snapshot.set_request_source_type(tp);
    }

    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.SetExplicitRequestSourceType
    pub fn set_explicit_request_source_type(&mut self, tp: String) {
        self.snapshot.set_explicit_request_source_type(tp);
    }

    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.SetVars
    pub fn set_vars(&mut self, vars: Variables) {
        self.snapshot.set_vars(vars);
    }

    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.GetVars
    pub fn get_vars(&self) -> Variables {
        self.snapshot.get_vars()
    }

    /// `Commit`: an invalid transaction is `ErrInvalidTxn`; otherwise the transaction is
    /// closed and, its MemDB being empty, the committer has no mutation and returns at once
    /// (`committer.mutations.Len() == 0`). There are no pessimistic locks to roll back: the
    /// read-only node takes none. A valid transaction's commit is observed in
    /// `TxnCmdHistogramWithCommit*` (txn.go:753-760, deferred after the valid check).
    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.Commit
    pub async fn commit(&mut self, _ctx: &Context) -> Result<(), TiKVError> {
        end_txn_observed(&mut self.valid, &self.snapshot.opts, TxnCmd::Commit)
    }

    /// `Rollback`: an invalid transaction is `ErrInvalidTxn`; otherwise it is closed. There
    /// is no committer (no pessimistic locks, no pipelined flush) to clean up. A valid
    /// transaction's rollback is observed in `TxnCmdHistogramWithRollback*` (txn.go:896,
    /// 945-949).
    // go-l3: ADR-0008 client-go txnkv/transaction KVTxn.Rollback
    pub fn rollback(&mut self) -> Result<(), TiKVError> {
        end_txn_observed(&mut self.valid, &self.snapshot.opts, TxnCmd::Rollback)
    }
}

/// The part `Commit` and `Rollback` of a transaction without mutations share: an invalid
/// transaction is `tikverr.ErrInvalidTxn` (TiDB's `kv.ErrInvalidTxn` after `ToTiDBErr`),
/// otherwise the transaction is closed (`KVTxn.close`: `valid = false`; the disk-full
/// option it also clears is a write option, not kept). A transaction ends once: a second
/// commit or rollback fails. Split out so that the state machine is tested without a TiKV
/// client.
// go-l3: ADR-0008 client-go txnkv/transaction KVTxn.close (with the valid check of Commit / Rollback)
fn end_txn(valid: &mut bool) -> Result<(), TiKVError> {
    if !*valid {
        return Err(TiKVError::Plain(tidb_kv::error::ErrInvalidTxn.clone()));
    }
    *valid = false;
    Ok(())
}

/// `Commit` / `Rollback` of a transaction without mutations, with their observation: an
/// invalid transaction fails before the clock starts (txn.go:732-734, 870-872); a valid one is
/// closed ([`end_txn`]) and observed in `TxnCmdHistogramWith<cmd>{Internal,General}`, the
/// scope by `KVTxn.isInternal` (txn.go:982-984: the request source it shares with its
/// snapshot, txn.go:230). `opts` are the snapshot's.
// go-l3: ADR-0008 client-go txnkv/transaction KVTxn.isInternal (with the observation of Commit / Rollback)
fn end_txn_observed(
    valid: &mut bool,
    opts: &parking_lot::Mutex<SnapshotOptions>,
    cmd: TxnCmd,
) -> Result<(), TiKVError> {
    if !*valid {
        return end_txn(valid);
    }
    let _observe = TxnCmdObserver::start(opts, cmd);
    end_txn(valid)
}

/// The deferred `TxnCmdHistogramWith<cmd>{Internal,General}.Observe(time.Since(start).Seconds())`
/// of client-go's `KVSnapshot.Get`, `batchGetKeysByRegions`, `KVTxn.Commit` and
/// `KVTxn.Rollback`: a drop guard, so the observation runs on every return, errors included,
/// as Go's `defer` does. The scope is read when it runs (`KVSnapshot.IsInternal` /
/// `KVTxn.isInternal` inside the deferred function), from the snapshot's request source.
// glue: drop guard of client-go's deferred txn command observation
struct TxnCmdObserver<'a> {
    opts: &'a parking_lot::Mutex<SnapshotOptions>,
    cmd: TxnCmd,
    start: std::time::Instant,
}

impl<'a> TxnCmdObserver<'a> {
    // glue: drop guard constructor (Go `defer func(start time.Time) {...}(time.Now())`)
    fn start(opts: &'a parking_lot::Mutex<SnapshotOptions>, cmd: TxnCmd) -> Self {
        TxnCmdObserver {
            opts,
            cmd,
            start: std::time::Instant::now(),
        }
    }
}

impl Drop for TxnCmdObserver<'_> {
    // glue: drop guard body (the deferred observation)
    fn drop(&mut self) {
        let internal =
            crate::copr::tikv::is_request_source_internal(&self.opts.lock().request_source);
        tidb_metrics::txn_cmd_duration(self.cmd, internal, self.start.elapsed().as_secs_f64());
    }
}

/// `txnsnapshot.NewTiKVSnapshot` / `SetSnapshotTS`'s sanity check.
// go-l3: ADR-0008 client-go txnkv/txnsnapshot NewTiKVSnapshot (sanity check)
fn check_snapshot_ts(ts: u64) {
    if ts >= i64::MAX as u64 && ts != u64::MAX {
        panic!("try to get snapshot with a large ts {ts}");
    }
}

/// The fields of client-go's `KVSnapshot` that its setters write.
#[derive(Clone, Debug)]
struct SnapshotOptions {
    version: u64,
    isolation_level: IsoLevel,
    priority: Priority,
    not_fill_cache: bool,
    replica_read_type: StoreReplicaReadType,
    sample_step: u32,
    task_id: u64,
    runtime_stats: Option<Arc<SnapshotRuntimeStats>>,
    is_staleness: bool,
    match_store_labels: Vec<metapb::StoreLabel>,
    resource_group_tag: Vec<u8>,
    resource_group_tagger: Option<Arc<ResourceGroupTagBuilder>>,
    rpc_target_observer: Option<tikv_client::RpcTargetObserver>,
    read_replica_scope: String,
    request_source: RequestSource,
    scan_batch_size: isize,
    resource_group_name: String,
    load_based_replica_read_threshold: Duration,
    read_timeout: Duration,
    vars: Variables,
    /// Bumped by the setters that need a new client-rust snapshot.
    generation: u64,
}

impl Default for SnapshotOptions {
    // go-l3: ADR-0008 client-go txnkv/txnsnapshot NewTiKVSnapshot (defaults)
    fn default() -> Self {
        SnapshotOptions {
            version: 0,
            isolation_level: IsoLevel::SI,
            priority: Priority::Normal,
            not_fill_cache: false,
            replica_read_type: StoreReplicaReadType::Leader,
            sample_step: 0,
            task_id: 0,
            runtime_stats: None,
            is_staleness: false,
            match_store_labels: Vec::new(),
            resource_group_tag: Vec::new(),
            resource_group_tagger: None,
            rpc_target_observer: None,
            read_replica_scope: String::new(),
            request_source: RequestSource::default(),
            // DefaultScanBatchSize
            scan_batch_size: 256,
            resource_group_name: String::new(),
            load_based_replica_read_threshold: Duration::ZERO,
            read_timeout: Duration::ZERO,
            // kv.DefaultVars
            vars: Variables::default(),
            generation: 0,
        }
    }
}

/// RAII drop guard that flushes a single call's `client-rust` [`tikv_client::SnapshotRuntimeStats`]
/// (`TimeDetail`, `ScanDetail`, RPC stats/errors, backoffs, and `ResolveLockTime`) into the
/// snapshot's [`SnapshotRuntimeStats`] on completion, error, or cancellation.
// glue: bridge client-rust per-snapshot SnapshotRuntimeStats into tidb-execdetails SnapshotRuntimeStats
struct SnapshotRuntimeStatsGuard {
    local: Arc<tikv_client::SnapshotRuntimeStats>,
    dst: Arc<SnapshotRuntimeStats>,
}

impl Drop for SnapshotRuntimeStatsGuard {
    // glue: flushes client-rust's per-call snapshot runtime stats on completion, error or cancellation
    fn drop(&mut self) {
        let snap = self.local.snapshot();
        self.dst.record_time_detail(TimeDetail {
            process_time: snap.time_detail.process_time,
            suspend_time: snap.time_detail.suspend_time,
            wait_time: snap.time_detail.wait_time,
            kv_read_wall_time: snap.time_detail.kv_read_wall_time,
            total_rpc_wall_time: snap.time_detail.total_rpc_wall_time,
        });
        self.dst.record_scan_detail(ScanDetail {
            total_keys: snap.scan_detail.total_keys,
            processed_keys: snap.scan_detail.processed_keys,
            processed_keys_size: snap.scan_detail.processed_keys_size,
            rocksdb_delete_skipped_count: snap.scan_detail.rocksdb_delete_skipped_count,
            rocksdb_key_skipped_count: snap.scan_detail.rocksdb_key_skipped_count,
            rocksdb_block_cache_hit_count: snap.scan_detail.rocksdb_block_cache_hit_count,
            rocksdb_block_read_count: snap.scan_detail.rocksdb_block_read_count,
            rocksdb_block_read_byte: snap.scan_detail.rocksdb_block_read_byte,
            rocksdb_block_read_duration: snap.scan_detail.rocksdb_block_read_duration,
            get_snapshot_duration: snap.scan_detail.get_snapshot_duration,
        });
        if !snap.rpc_stats.rpc_stats.is_empty()
            || !snap.rpc_stats.err_stats.is_empty()
            || snap.rpc_stats.other_err_cnt > 0
        {
            self.dst.record_rpc_stats(&RegionRequestRuntimeStats {
                rpc_stats_list: snap
                    .rpc_stats
                    .rpc_stats
                    .into_iter()
                    .map(|s| RPCRuntimeStats {
                        cmd: s.cmd.to_owned(),
                        count: s.count,
                        consume: s.consume_nanos,
                    })
                    .collect(),
                error_stats: RequestErrorStats {
                    err_stats: snap.rpc_stats.err_stats,
                    other_err_cnt: snap.rpc_stats.other_err_cnt,
                },
            });
        }
        for (kind, times) in snap.backoff_times {
            let sleep_ms = snap.backoff_sleep_ms.get(kind).copied().unwrap_or(0) as usize;
            self.dst.record_backoff(kind, times as usize, sleep_ms);
        }
        if snap.resolve_lock_time > 0 {
            self.dst.record_resolve_lock_time(snap.resolve_lock_time);
        }
    }
}

/// Attaches a fresh per-call `client-rust` [`tikv_client::SnapshotRuntimeStats`] to `snap` when
/// `dst` is `Some` (and clears it when `None`), returning a guard that flushes accumulated
/// snapshot stats into `dst` on drop.
// glue: opt-in per-snapshot SnapshotRuntimeStats bridge
fn attach_snapshot_runtime_stats(
    snap: &mut tikv_client::Snapshot,
    dst: Option<&Arc<SnapshotRuntimeStats>>,
) -> Option<SnapshotRuntimeStatsGuard> {
    match dst {
        Some(dst) => {
            let local = Arc::new(tikv_client::SnapshotRuntimeStats::new());
            snap.set_runtime_stats(Some(Arc::clone(&local)));
            Some(SnapshotRuntimeStatsGuard {
                local,
                dst: Arc::clone(dst),
            })
        }
        None => {
            snap.set_runtime_stats(None);
            None
        }
    }
}

// glue: D14.3 attach opt-in RpcTraceObserver to client-rust Snapshot, flushing spans on Drop
fn attach_snapshot_rpc_trace_observer(
    snap: &mut tikv_client::Snapshot,
    trace_span: Option<&tidb_execdetails::tracing::util::SpanHandle>,
) -> Option<Box<crate::trace_bridge::RpcTraceSpanCollector>> {
    match trace_span {
        Some(span) => {
            let collector = Box::new(crate::trace_bridge::RpcTraceSpanCollector::new(
                span.clone(),
            ));
            snap.set_rpc_trace_observer(Some(collector.observer()));
            Some(collector)
        }
        None => {
            snap.set_rpc_trace_observer(None);
            None
        }
    }
}

/// `injectTraceClient` injects trace info to the tikv request.
///
/// Go wraps client-go's RPC client: `SendRequest` and `SendRequestAsync` both set
/// `req.Context.SourceStmt.{ConnectionId, SessionAlias}` from `tracing.TraceInfoFromContext(ctx)`
/// before sending (`SendRequestAsync` is the client-go send path of the async batch get,
/// `performance.enable-async-batch-get`). client-rust replaces client-go (ADR 0008) and has one
/// async send path for every request: this function reads the trace info of the context, and
/// client-rust's `set_source_stmt` puts it on each request the snapshot sends (get, batch get,
/// scan, and the TiKV coprocessor through `CopSender`). The TiDB-endpoint coprocessor RPCs that
/// bypass client-rust do the same in `copr::client_rust::apply_source_stmt_to_cop_req`.
// go: pkg/store/driver/tikv_driver.go injectTraceClient.SendRequest L3
// go: pkg/store/driver/tikv_driver.go injectTraceClient.SendRequestAsync L3
fn source_stmt_from_ctx(ctx: &Context) -> Option<tikv_client::SourceStmtInfo> {
    ctx.trace_info().map(|info| tikv_client::SourceStmtInfo {
        connection_id: info.connection_id,
        session_alias: info.session_alias.clone(),
    })
}

/// Shared cancellation and local per-attempt `TiKVClientReadTimeout` wrapper around client-rust
/// RPCs, preventing stalled regions from falling back to client-rust's 30s/60s defaults.
///
/// Callers pin `fut` in-place *after* constructing `scope` (`ExecDetailsScope::new`) and pass
/// `Pin<&mut F>` here. Taking `Pin<&mut F>` (8 bytes) instead of `F` by value avoids Rust's
/// `async fn` upvar + `pin!` double-storage of large RPC futures, keeping `KVSnapshot::get`
/// well below jemalloc's 32 KiB `tcache_max`.
// glue: N3 cancellation + local per-attempt TiKVClientReadTimeout enforcement
async fn run_with_cancel_and_timeout<T, F>(
    kill_cancel: Option<&KillCancel>,
    killed: Option<&Arc<AtomicU32>>,
    read_timeout: Option<Duration>,
    scope: &super::ExecDetailsScope<'_>,
    fut: std::pin::Pin<&mut F>,
) -> Result<T, TiKVError>
where
    F: std::future::Future<Output = tikv_client::Result<T>>,
{
    let timeout = read_timeout.filter(|d| !d.is_zero());
    let killed_err = |kc: Option<&KillCancel>, sig: u32| -> TiKVError {
        if let Some(kc) = kc {
            TiKVError::Plain(store_signal_to_error_for_cancel(Some(kc), kc.signal()))
        } else {
            TiKVError::Plain(store_signal_to_error(sig))
        }
    };
    let timed_out_err = |d: Duration| -> TiKVError {
        TiKVError::Client(Box::new(tikv_client::Error::StringError(format!(
            "KV read timed out after {}ms",
            d.as_millis()
        ))))
    };

    if let Some(kc) = kill_cancel
        && kc.is_killed()
    {
        return Err(killed_err(Some(kc), 0));
    }
    if let Some(k) = killed {
        let sig = k.load(Ordering::Relaxed);
        if sig != 0 {
            return Err(killed_err(kill_cancel, sig));
        }
    }

    match (kill_cancel, timeout) {
        (Some(kc), Some(d)) => {
            tokio::select! {
                biased;
                _ = kc.cancelled() => Err(killed_err(Some(kc), 0)),
                timed = tokio::time::timeout(d, scope.run(fut)) => match timed {
                    Ok(res) => res.map_err(TiKVError::from),
                    Err(_) => Err(timed_out_err(d)),
                },
            }
        }
        (Some(kc), None) => {
            tokio::select! {
                biased;
                _ = kc.cancelled() => Err(killed_err(Some(kc), 0)),
                res = scope.run(fut) => res.map_err(TiKVError::from),
            }
        }
        (None, Some(d)) => match tokio::time::timeout(d, scope.run(fut)).await {
            Ok(res) => res.map_err(TiKVError::from),
            Err(_) => Err(timed_out_err(d)),
        },
        (None, None) => scope.run(fut).await.map_err(TiKVError::from),
    }
}

/// client-go `txnsnapshot.KVSnapshot` over a client-rust snapshot.
pub struct KVSnapshot {
    store: Arc<KVStore>,
    opts: parking_lot::Mutex<SnapshotOptions>,
    /// The client-rust snapshot `(generation, applied_resource_group_tag, snapshot)`, built at
    /// the first read after options or the effective resource group tag changed. Held across the
    /// read (an async lock, M-LOCK).
    inner: tokio::sync::Mutex<Option<(u64, Vec<u8>, tikv_client::Snapshot)>>,
}

impl KVSnapshot {
    // glue: maps Priority to optional client-rust CommandPri (preserving None on PriorityNormal so MaxTS keeps High)
    fn command_priority(priority: Priority) -> Option<kvrpcpb::CommandPri> {
        match priority {
            Priority::Normal => None,
            Priority::Low => Some(kvrpcpb::CommandPri::Low),
            Priority::High => Some(kvrpcpb::CommandPri::High),
        }
    }

    // glue: formats RequestSource into optional wire Context.request_source
    fn wire_request_source(source: &RequestSource) -> Option<String> {
        if *source == RequestSource::default() {
            None
        } else {
            Some(crate::copr::tikv::get_request_source(source))
        }
    }

    /// Resolves `Context.resource_group_tag` for a request whose first key is `first_key`:
    /// an explicit non-empty `resource_group_tag` takes precedence over `resource_group_tagger`,
    /// mirroring client-go `txnsnapshot/snapshot.go:619,811` and `scan.go:261`.
    // glue: computes effective resource_group_tag from static tag or dynamic tagger
    fn resolve_resource_group_tag(o: &SnapshotOptions, first_key: &[u8]) -> Vec<u8> {
        if !o.resource_group_tag.is_empty() {
            return o.resource_group_tag.clone();
        }
        match &o.resource_group_tagger {
            Some(tagger) => crate::util::resourcegrouptag::encode_tag_with_key(tagger, first_key),
            None => Vec::new(),
        }
    }

    /// Maps `SnapshotOptions` and a resolved `resource_group_tag` to
    /// `tikv_client::TransactionOptions` (priority, request_source, not_fill_cache, task_id,
    /// resource_group_tag/name, replica_read, backoff budget, and read_timeout).
    // glue: translates SnapshotOptions into client-rust TransactionOptions
    fn transaction_options_with_tag(
        o: &SnapshotOptions,
        resource_group_tag: Vec<u8>,
    ) -> TransactionOptions {
        let mut max_sleep = getMaxBackoff;
        if o.vars.backoff_weight > 0 {
            max_sleep = max_sleep.wrapping_mul(o.vars.backoff_weight);
        }
        let budget = Backoff::time_budget(max_sleep.max(0) as u64);
        let replica_read =
            super::options::to_client_replica_read(o.replica_read_type, &o.match_store_labels);
        let mut options = TransactionOptions::new_optimistic()
            .read_only()
            .retry_options(RetryOptions::new(budget.clone(), budget))
            .priority(Self::command_priority(o.priority))
            .request_source(Self::wire_request_source(&o.request_source))
            .not_fill_cache(o.not_fill_cache)
            .task_id(o.task_id)
            .resource_group_tag(resource_group_tag)
            .resource_group_name(o.resource_group_name.clone())
            .replica_read(replica_read)
            // `Get` / `BatchGet` call `req.EnableStaleWithMixedReplicaRead()` when the snapshot
            // is a stale read (client-go snapshot.go:627, :821); client-rust's scanner never
            // does, as client-go's `Scanner`.
            .stale_read(o.is_staleness);
        if !o.read_timeout.is_zero() {
            options = options.read_timeout(Some(o.read_timeout));
        }
        options
    }

    /// Maps `SnapshotOptions` to `tikv_client::TransactionOptions` for a request whose first
    /// key is `first_key`.
    // glue: translates SnapshotOptions into client-rust TransactionOptions for a request key
    #[cfg(test)]
    fn transaction_options_for_key(o: &SnapshotOptions, first_key: &[u8]) -> TransactionOptions {
        let tag = Self::resolve_resource_group_tag(o, first_key);
        Self::transaction_options_with_tag(o, tag)
    }

    /// Maps `SnapshotOptions` to `tikv_client::TransactionOptions` with an empty key (used by
    /// unit tests that do not exercise dynamic key tagging).
    // glue: translates SnapshotOptions into client-rust TransactionOptions
    #[cfg(test)]
    fn transaction_options(o: &SnapshotOptions) -> TransactionOptions {
        Self::transaction_options_for_key(o, &[])
    }

    /// A client-rust snapshot for the given options and resolved tag: client-go's budget per read
    /// (`NewBackofferWithVars(getMaxBackoff, s.vars)`, client-rust#12), for region errors and
    /// lock waits alike, and `tikv_client_read_timeout`.
    // glue: builds the client-rust snapshot the reads go through
    fn new_client_snapshot_with_tag(
        &self,
        o: &SnapshotOptions,
        resource_group_tag: Vec<u8>,
    ) -> tikv_client::Snapshot {
        let options = Self::transaction_options_with_tag(o, resource_group_tag);
        let mut snap = self
            .store
            .client
            .snapshot(Timestamp::from_version(o.version), options);
        if let Some(observer) = &o.rpc_target_observer {
            snap.set_rpc_target_observer(Some(observer.clone()));
        }
        snap
    }

    /// Refuses snapshot options that `client-rust` cannot read faithfully (RC-check-TS and
    /// `learner` replica read per Constitution Art. 5 / ruling R44). `point_read`: a `Get` /
    /// `BatchGet`, whose stale read replaces the replica read type with Mixed
    /// (`req.EnableStaleWithMixedReplicaRead()`, client-go `txnsnapshot/snapshot.go:627`,
    /// `:821`), so a stale point read never reads a learner and is not refused; a scan keeps
    /// the snapshot's replica read type (`scan.go:245`), stale or not.
    // glue: refuses RC-check-TS and learner replica read (Constitution Art. 5, ruling R44)
    fn check_supported(&self, point_read: bool) -> Result<(), TiKVError> {
        Self::check_options_supported(&self.opts.lock(), point_read)
    }

    // glue: testable core of KVSnapshot::check_supported
    fn check_options_supported(o: &SnapshotOptions, point_read: bool) -> Result<(), TiKVError> {
        if o.isolation_level == IsoLevel::RCCheckTS {
            return Err(TiKVError::Plain(Error::plain(
                "the RC check-ts read (tidb_rc_read_check_ts) is not supported by client-rust",
            )));
        }
        if o.replica_read_type == StoreReplicaReadType::Learner && !(point_read && o.is_staleness) {
            return Err(TiKVError::Plain(
                tidb_base::dbterror::plannererrors::ErrNotSupportedYet.gen_with_stack_by_args(
                    vec![tidb_base::gofmt::Arg::from(
                        "tidb_replica_read='learner' ('learner' is not supported)",
                    )],
                ),
            ));
        }
        Ok(())
    }

    /// `KVSnapshot.checkCommitTSRequired` for the snapshot tier: client-rust returns no commit
    /// TS, so a required one is always missing.
    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.checkCommitTSRequired
    fn check_commit_ts_required(
        &self,
        require_commit_ts: bool,
        commit_ts: u64,
        key: &[u8],
    ) -> Result<(), TiKVError> {
        if !require_commit_ts || commit_ts > 0 {
            return Ok(());
        }
        let err_msg = "commit timestamp is required but not returned";
        let key_str = tidb_base::redact::key(key);
        let stack =
            tidb_base::errors::format_backtrace_string(&std::backtrace::Backtrace::force_capture());
        tidb_base::log_error!(
            err_msg,
            "txnStartTS" => self.opts.lock().version,
            "key" => key_str.as_str(),
            "stack" => stack.as_str(),
        );
        Err(TiKVError::Plain(Error::plain(err_msg)))
    }

    /// `KVSnapshot.Get`: the value of `k`, `NotExist` when there is none (or it is empty).
    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.Get
    pub async fn get(
        &self,
        ctx: &Context,
        k: &[u8],
        options: &[GetOption],
    ) -> Result<ValueEntry, TiKVError> {
        let return_commit_ts = options.contains(&GetOption::ReturnCommitTS);
        // snapshot.go:707-713: the deferred `TxnCmdHistogramWithGet*` observation.
        let _observe = TxnCmdObserver::start(&self.opts, TxnCmd::Get);
        self.check_supported(true)?;
        let (version, read_timeout, kill_cancel, killed, exec_details, ru_details, runtime_stats) = {
            let o = self.opts.lock();
            (
                o.version,
                // Enforce local timeout ONLY on internal control-plane reads (`MetaReadPolicy`, `#591`);
                // user reads let `TransactionOptions::read_timeout` fail over to followers cleanly.
                (o.request_source.request_source_internal && !o.read_timeout.is_zero())
                    .then_some(o.read_timeout),
                ctx.kill_cancel()
                    .cloned()
                    .or_else(|| o.vars.kill_cancel.clone()),
                o.vars.killed.clone(),
                ctx.exec_details()
                    .cloned()
                    .or_else(|| o.vars.exec_details.clone()),
                ctx.ru_details()
                    .cloned()
                    .or_else(|| o.vars.ru_details.clone()),
                o.runtime_stats.clone(),
            )
        };
        let trace_span = ctx.trace_span().cloned();
        let source_stmt = source_stmt_from_ctx(ctx);
        let _get_region =
            tidb_execdetails::tracing::util::start_region(trace_span.as_ref(), "tikvSnapshot.get");
        let scope =
            super::ExecDetailsScope::new_with_ru(exec_details.as_ref(), ru_details.as_ref());
        let fut = std::pin::pin!(async {
            let mut inner = self.inner.lock().await;
            let snap = self.client_snapshot(&mut inner, k);
            let _stats_guard = attach_snapshot_runtime_stats(snap, runtime_stats.as_ref());
            let _trace_guard = attach_snapshot_rpc_trace_observer(snap, trace_span.as_ref());
            snap.set_source_stmt(source_stmt);
            let res = snap.get(k.to_vec()).await;
            snap.set_rpc_trace_observer(None);
            snap.set_source_stmt(None);
            res
        });
        let value = run_with_cancel_and_timeout(
            kill_cancel.as_ref(),
            killed.as_ref(),
            read_timeout,
            &scope,
            fut,
        )
        .await?;
        self.store.check_visibility(version)?;
        let entry = match value {
            Some(v) if !v.is_empty() => tidb_kv::kv::new_value_entry(v, 0),
            _ => return Err(TiKVError::NotExist),
        };
        self.check_commit_ts_required(return_commit_ts, entry.commit_ts, k)?;
        Ok(entry)
    }

    /// `KVSnapshot.BatchGet`: the values of the keys that exist (and are not empty).
    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.BatchGet
    pub async fn batch_get(
        &self,
        ctx: &Context,
        keys: &[Vec<u8>],
        options: &[BatchGetOption],
    ) -> Result<std::collections::HashMap<Vec<u8>, ValueEntry>, TiKVError> {
        let return_commit_ts = options.contains(&BatchGetOption::ReturnCommitTS);
        let mut m = std::collections::HashMap::new();
        if keys.is_empty() {
            return Ok(m);
        }
        // snapshot.go:463-469: `batchGetKeysByRegions`' deferred `TxnCmdHistogramWithBatchGet*`
        // observation, reached once there are keys to read (snapshot.go:277-279). Its
        // region-error retries call it again (`:662`, `snapshot_async.go:211`); the fork
        // retries inside `batch_get`, so this observes once per call.
        let _observe = TxnCmdObserver::start(&self.opts, TxnCmd::BatchGet);
        self.check_supported(true)?;
        let (version, read_timeout, kill_cancel, killed, exec_details, ru_details, runtime_stats) = {
            let o = self.opts.lock();
            (
                o.version,
                // Enforce local timeout ONLY on internal control-plane reads (`MetaReadPolicy`, `#591`);
                // user reads let `TransactionOptions::read_timeout` fail over to followers cleanly.
                (o.request_source.request_source_internal && !o.read_timeout.is_zero())
                    .then_some(o.read_timeout),
                ctx.kill_cancel()
                    .cloned()
                    .or_else(|| o.vars.kill_cancel.clone()),
                o.vars.killed.clone(),
                ctx.exec_details()
                    .cloned()
                    .or_else(|| o.vars.exec_details.clone()),
                ctx.ru_details()
                    .cloned()
                    .or_else(|| o.vars.ru_details.clone()),
                o.runtime_stats.clone(),
            )
        };
        let trace_span = ctx.trace_span().cloned();
        let source_stmt = source_stmt_from_ctx(ctx);
        let scope =
            super::ExecDetailsScope::new_with_ru(exec_details.as_ref(), ru_details.as_ref());
        let fut = std::pin::pin!(async {
            let first_key = keys.first().map_or(&[][..], Vec::as_slice);
            let mut inner = self.inner.lock().await;
            let snap = self.client_snapshot(&mut inner, first_key);
            let _stats_guard = attach_snapshot_runtime_stats(snap, runtime_stats.as_ref());
            let _trace_guard = attach_snapshot_rpc_trace_observer(snap, trace_span.as_ref());
            snap.set_source_stmt(source_stmt);
            let res = snap.batch_get(keys.to_vec()).await;
            snap.set_rpc_trace_observer(None);
            snap.set_source_stmt(None);
            res
        });
        let pairs: Vec<tikv_client::KvPair> = run_with_cancel_and_timeout(
            kill_cancel.as_ref(),
            killed.as_ref(),
            read_timeout,
            &scope,
            fut,
        )
        .await?
        .collect();
        self.store.check_visibility(version)?;
        for pair in pairs {
            let (k, v) = (Vec::<u8>::from(pair.0), pair.1);
            if v.is_empty() {
                continue;
            }
            self.check_commit_ts_required(return_commit_ts, 0, &k)?;
            m.insert(k, tidb_kv::kv::new_value_entry(v, 0));
        }
        Ok(m)
    }

    /// Opens a streaming forward (`reverse = false`) or reverse (`reverse = true`) scanner over
    /// `[start, end)` (`end` empty = unbounded) and positions it on the first entry.
    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.Iter / IterReverse
    pub async fn scan_stream(
        &self,
        start: &[u8],
        end: &[u8],
        reverse: bool,
    ) -> Result<KVStreamScanner, TiKVError> {
        self.scan_stream_with_context(&Context::background(), start, end, reverse)
            .await
    }

    /// Context-aware variant of [`Self::scan_stream`] honoring `ctx.kill_cancel`.
    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.Iter / IterReverse (with Context)
    pub async fn scan_stream_with_context(
        &self,
        ctx: &Context,
        start: &[u8],
        end: &[u8],
        reverse: bool,
    ) -> Result<KVStreamScanner, TiKVError> {
        self.check_supported(false)?;
        if !end.is_empty() && start >= end {
            return Ok(KVStreamScanner::empty(
                Arc::clone(&self.store),
                self.version(),
            ));
        }

        let o = self.opts.lock().clone();
        // Enforce local per-page `TiKVClientReadTimeout` ONLY for internal/control-plane meta scans
        // (`MetaReadPolicy`, `#591`). User-session scans follow client-go `txnsnapshot/scan.go:265`
        // with no local per-page timeout.
        let read_timeout = (o.request_source.request_source_internal && !o.read_timeout.is_zero())
            .then_some(o.read_timeout);
        let first_key = if reverse { end } else { start };
        let rg_tag = Self::resolve_resource_group_tag(&o, first_key);
        let kill_cancel = ctx.kill_cancel().cloned().or(o.vars.kill_cancel);
        let exec_details = ctx.exec_details().cloned().or(o.vars.exec_details);
        let ru_details = ctx.ru_details().cloned().or(o.vars.ru_details);
        let range = BoundRange::new(
            std::ops::Bound::Included(tikv_client::Key::from(start.to_vec())),
            if end.is_empty() {
                std::ops::Bound::Unbounded
            } else {
                std::ops::Bound::Excluded(tikv_client::Key::from(end.to_vec()))
            },
        );
        let batch_size = if o.scan_batch_size <= 0 {
            256
        } else {
            o.scan_batch_size.min(u32::MAX as isize) as u32
        };
        // Match client-go `txnsnapshot/scan.go:265`: scans never set wire `max_execution_duration_ms`
        // from `snapshot.read_timeout` (only `Get`/`BatchGet` do); `KVStreamScanner` enforces local
        // per-page `read_timeout` only on internal/meta scans (`#591`).
        let scan_opts = ScanOptions::default()
            .reverse(reverse)
            .batch_size(batch_size)
            .sample_step(o.sample_step)
            .not_fill_cache(o.not_fill_cache)
            .task_id(o.task_id)
            .resource_group_tag(rg_tag.clone())
            .resource_group_name(o.resource_group_name)
            .priority(Self::command_priority(o.priority))
            .request_source(Self::wire_request_source(&o.request_source))
            .replica_read(Some(super::options::to_client_replica_read(
                o.replica_read_type,
                &o.match_store_labels,
            )));

        // Acquire the snapshot lock only long enough to construct the owned KVScanner (0 RPCs)
        // and drop the MutexGuard before running network RPCs.
        let trace_collector = ctx.trace_span().map(|span| {
            Box::new(crate::trace_bridge::RpcTraceSpanCollector::new(
                span.clone(),
            ))
        });
        let source_stmt = source_stmt_from_ctx(ctx);
        let scanner = {
            let mut inner = self.inner.lock().await;
            let snap = self.client_snapshot_with_tag(&mut inner, rg_tag);
            snap.set_rpc_trace_observer(trace_collector.as_ref().map(|c| c.observer()));
            snap.set_source_stmt(source_stmt);
            let scanner = snap.scanner_with_options(range, scan_opts);
            snap.set_rpc_trace_observer(None);
            snap.set_source_stmt(None);
            scanner
        };

        let mut stream = KVStreamScanner {
            store: Arc::clone(&self.store),
            version: o.version,
            read_timeout,
            kill_cancel,
            killed: o.vars.killed,
            exec_details,
            ru_details,
            trace_collector,
            scanner: Some(scanner),
            current: None,
        };
        stream.next().await?;
        Ok(stream)
    }

    /// The snapshot's timestamp (`KVSnapshot.version`).
    // glue: accessor
    pub fn version(&self) -> u64 {
        self.opts.lock().version
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetIsolationLevel
    pub fn set_isolation_level(&self, level: IsoLevel) {
        self.opts.lock().isolation_level = level;
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetPriority
    pub fn set_priority(&self, priority: Priority) {
        self.opts.lock().priority = priority;
        self.invalidate();
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetNotFillCache
    pub fn set_not_fill_cache(&self, b: bool) {
        self.opts.lock().not_fill_cache = b;
        self.invalidate();
    }

    /// `SetSnapshotTS` resets the timestamp for reads (and the lock sets with it).
    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetSnapshotTS
    pub fn set_snapshot_ts(&self, ts: u64) {
        // Sanity check for snapshot version.
        check_snapshot_ts(ts);
        self.opts.lock().version = ts;
        self.invalidate();
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetReplicaRead
    pub fn set_replica_read(&self, read_type: StoreReplicaReadType) {
        self.opts.lock().replica_read_type = read_type;
        self.invalidate();
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetSampleStep
    pub fn set_sample_step(&self, step: u32) {
        self.opts.lock().sample_step = step;
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetTaskID
    pub fn set_task_id(&self, id: u64) {
        self.opts.lock().task_id = id;
        self.invalidate();
    }

    /// `SetRuntimeStats`: attaches or clears the per-snapshot [`SnapshotRuntimeStats`] sink
    /// (`client-go` `KVSnapshot.SetRuntimeStats`).
    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetRuntimeStats
    pub fn set_runtime_stats(&self, stats: Option<Arc<SnapshotRuntimeStats>>) {
        self.opts.lock().runtime_stats = stats;
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetIsStalenessReadOnly
    pub fn set_is_staleness_read_only(&self, b: bool) {
        self.opts.lock().is_staleness = b;
        self.invalidate();
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetMatchStoreLabels
    pub fn set_match_store_labels(&self, labels: Vec<metapb::StoreLabel>) {
        self.opts.lock().match_store_labels = labels;
        self.invalidate();
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetResourceGroupTag
    pub fn set_resource_group_tag(&self, tag: Vec<u8>) {
        self.opts.lock().resource_group_tag = tag;
        self.invalidate();
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetResourceGroupTagger
    pub fn set_resource_group_tagger(&self, tagger: Option<Arc<ResourceGroupTagBuilder>>) {
        self.opts.lock().resource_group_tagger = tagger;
        self.invalidate();
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetRPCInterceptor
    pub fn set_rpc_interceptor(
        &self,
        interceptor: Option<Arc<dyn tidb_kv::option::KvExecCounterHook>>,
    ) {
        let observer = interceptor
            .map(|hook| tikv_client::RpcTargetObserver::new(move |addr: &str| hook.mark(addr)));
        self.opts.lock().rpc_target_observer = observer;
        self.invalidate();
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetReadReplicaScope
    pub fn set_read_replica_scope(&self, scope: String) {
        self.opts.lock().read_replica_scope = scope;
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetRequestSourceInternal
    pub fn set_request_source_internal(&self, internal: bool) {
        self.opts.lock().request_source.request_source_internal = internal;
        self.invalidate();
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetRequestSourceType
    pub fn set_request_source_type(&self, tp: String) {
        self.opts.lock().request_source.request_source_type = tp;
        self.invalidate();
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetExplicitRequestSourceType
    pub fn set_explicit_request_source_type(&self, tp: String) {
        self.opts.lock().request_source.explicit_request_source_type = tp;
        self.invalidate();
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetScanBatchSize
    pub fn set_scan_batch_size(&self, batch_size: isize) {
        self.opts.lock().scan_batch_size = batch_size;
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetResourceGroupName
    pub fn set_resource_group_name(&self, name: String) {
        self.opts.lock().resource_group_name = name;
        self.invalidate();
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetLoadBasedReplicaReadThreshold
    pub fn set_load_based_replica_read_threshold(&self, threshold: Duration) {
        self.opts.lock().load_based_replica_read_threshold = threshold;
    }

    /// `SetKVReadTimeout`: `tikv_client_read_timeout` (client-rust's `read_timeout`).
    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetKVReadTimeout
    pub fn set_kv_read_timeout(&self, read_timeout: Duration) {
        self.opts.lock().read_timeout = read_timeout;
        self.invalidate();
    }

    /// `SetVars`: updates `Variables` (`backoff_weight`, `killed`, `kill_cancel`).
    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.SetVars
    pub fn set_vars(&self, vars: Variables) {
        self.opts.lock().vars = vars;
        self.invalidate();
    }

    /// `GetVars`: returns a clone of the snapshot's [`Variables`].
    // go-l3: ADR-0008 client-go txnkv/txnsnapshot KVSnapshot.GetVars
    pub fn get_vars(&self) -> Variables {
        self.opts.lock().vars.clone()
    }

    /// Makes the next read build a client-rust snapshot with the new options (a read in
    /// flight keeps its snapshot; Go's setters race with reads the same way).
    // glue: rebuild after snapshot options affecting TransactionOptions change
    fn invalidate(&self) {
        let mut o = self.opts.lock();
        o.generation = o.generation.wrapping_add(1);
    }

    /// The client-rust snapshot for the current options and resolved resource group tag, built
    /// when there is none, when options changed, or when a dynamic `ResourceGroupTagger` produces
    /// a different tag for `first_key` (e.g., index key followed by row key on one snapshot).
    /// Clones `SnapshotOptions` only when rebuilding.
    // glue: lazily (re)builds the client-rust snapshot
    fn client_snapshot<'s>(
        &self,
        inner: &'s mut Option<(u64, Vec<u8>, tikv_client::Snapshot)>,
        first_key: &[u8],
    ) -> &'s mut tikv_client::Snapshot {
        let (tag, rebuild) = {
            let o = self.opts.lock();
            let tag = Self::resolve_resource_group_tag(&o, first_key);
            let rebuild = if o.version == u64::MAX
                || inner
                    .as_ref()
                    .is_none_or(|(g, applied_tag, _)| *g != o.generation || *applied_tag != tag)
            {
                Some(o.clone())
            } else {
                None
            };
            (tag, rebuild)
        };
        // A MaxTS read reads the latest committed value every time, and client-go caches no
        // read (`s.mu.cached` is filled only by pessimistic locks). The client-rust snapshot
        // keeps every value it read in its buffer, so a MaxTS snapshot that is read again (the
        // point get executor a prepared statement keeps, `ExecStmt.PointGet`) would return
        // the first value forever: build a new one for every MaxTS read.
        if let Some(o) = rebuild {
            let snap = self.new_client_snapshot_with_tag(&o, tag.clone());
            *inner = Some((o.generation, tag, snap));
        }
        &mut inner.as_mut().expect("just built").2
    }

    /// Reuses the cached client-rust snapshot when `(generation, applied_tag)` still matches and
    /// `version != u64::MAX`, taking a pre-resolved tag to avoid resolving it twice on scans.
    // glue: lazily (re)builds the client-rust snapshot from a pre-resolved tag
    fn client_snapshot_with_tag<'s>(
        &self,
        inner: &'s mut Option<(u64, Vec<u8>, tikv_client::Snapshot)>,
        tag: Vec<u8>,
    ) -> &'s mut tikv_client::Snapshot {
        let rebuild = {
            let o = self.opts.lock();
            if o.version == u64::MAX
                || inner
                    .as_ref()
                    .is_none_or(|(g, applied_tag, _)| *g != o.generation || *applied_tag != tag)
            {
                Some(o.clone())
            } else {
                None
            }
        };
        if let Some(o) = rebuild {
            let snap = self.new_client_snapshot_with_tag(&o, tag.clone());
            *inner = Some((o.generation, tag, snap));
        }
        &mut inner.as_mut().expect("just built").2
    }
}

/// client-go `txnsnapshot.Scanner` over an owned client-rust [`KVScanner`].
pub struct KVStreamScanner {
    store: Arc<KVStore>,
    version: u64,
    read_timeout: Option<Duration>,
    kill_cancel: Option<KillCancel>,
    killed: Option<Arc<AtomicU32>>,
    exec_details: Option<Arc<AtomicExecDetails>>,
    ru_details: Option<Arc<AtomicRUDetails>>,
    trace_collector: Option<Box<crate::trace_bridge::RpcTraceSpanCollector>>,
    scanner: Option<KVScanner>,
    current: Option<(Key, Vec<u8>)>,
}

impl KVStreamScanner {
    // glue: creates an immediately invalid empty scanner (0 RPCs)
    fn empty(store: Arc<KVStore>, version: u64) -> Self {
        Self {
            store,
            version,
            read_timeout: None,
            kill_cancel: None,
            killed: None,
            exec_details: None,
            ru_details: None,
            trace_collector: None,
            scanner: None,
            current: None,
        }
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot Scanner.Valid
    pub fn valid(&self) -> bool {
        self.current.is_some()
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot Scanner.Key
    pub fn key(&self) -> &Key {
        self.current.as_ref().map_or(&EMPTY_KEY, |(k, _)| k)
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot Scanner.Value
    pub fn value(&self) -> &[u8] {
        self.current.as_ref().map_or(&[], |(_, v)| v.as_slice())
    }

    /// `Scanner.Next`: advances to the next entry or invalidates on EOF / error.
    // go-l3: ADR-0008 client-go txnkv/txnsnapshot Scanner.Next
    pub async fn next(&mut self) -> Result<(), TiKVError> {
        self.current = None;
        let Some(mut scanner) = self.scanner.take() else {
            return Err(TiKVError::Plain(Error::plain(
                "scanner iterator is invalid",
            )));
        };
        let kill_cancel = self.kill_cancel.clone();
        let killed = self.killed.clone();
        let read_timeout = self.read_timeout;
        let exec_details = self.exec_details.clone();
        let ru_details = self.ru_details.clone();
        loop {
            if let Some(kc) = kill_cancel.as_ref()
                && kc.is_killed()
            {
                scanner.close();
                return Err(TiKVError::Plain(store_signal_to_error_for_cancel(
                    Some(kc),
                    kc.signal(),
                )));
            }
            if let Some(k) = killed.as_ref() {
                let sig = k.load(Ordering::Relaxed);
                if sig != 0 {
                    scanner.close();
                    return Err(TiKVError::Plain(store_signal_to_error(sig)));
                }
            }

            if scanner.current_page_remaining() > 0 {
                let needs_rpc = scanner.next_pair_needs_lock_resolution();
                let res = if needs_rpc {
                    let scope = super::ExecDetailsScope::new_with_ru(
                        exec_details.as_ref(),
                        ru_details.as_ref(),
                    );
                    let fut = std::pin::pin!(scanner.next_in_page());
                    run_with_cancel_and_timeout(
                        kill_cancel.as_ref(),
                        killed.as_ref(),
                        read_timeout,
                        &scope,
                        fut,
                    )
                    .await
                } else {
                    scanner.next_in_page().await.map_err(TiKVError::from)
                };
                match res {
                    Ok(Some(pair)) => {
                        if needs_rpc && let Err(err) = self.store.check_visibility(self.version) {
                            self.finish_scanner(scanner);
                            return Err(err);
                        }
                        self.current = Some((Key(Vec::<u8>::from(pair.0)), pair.1));
                        self.scanner = Some(scanner);
                        return Ok(());
                    }
                    Ok(None) => {
                        if needs_rpc && let Err(err) = self.store.check_visibility(self.version) {
                            self.finish_scanner(scanner);
                            return Err(err);
                        }
                        if !scanner.has_more_pages() {
                            self.finish_scanner(scanner);
                            return Ok(());
                        }
                    }
                    Err(err) => {
                        self.finish_scanner(scanner);
                        return Err(err);
                    }
                }
            } else if !scanner.has_more_pages() {
                self.finish_scanner(scanner);
                return Ok(());
            }

            let page_res = {
                let scope = super::ExecDetailsScope::new_with_ru(
                    exec_details.as_ref(),
                    ru_details.as_ref(),
                );
                let fut = std::pin::pin!(scanner.next_page());
                run_with_cancel_and_timeout(
                    kill_cancel.as_ref(),
                    killed.as_ref(),
                    read_timeout,
                    &scope,
                    fut,
                )
                .await
            };
            let status = match page_res {
                Ok(status) => status,
                Err(err) => {
                    self.finish_scanner(scanner);
                    return Err(err);
                }
            };
            match status {
                PageStatus::Fetched { .. } => {
                    // client-go scan.go:293-296: check GC visibility on every page RPC
                    // (including 0-row pages).
                    if let Err(err) = self.store.check_visibility(self.version) {
                        self.finish_scanner(scanner);
                        return Err(err);
                    }
                }
                PageStatus::Exhausted => {
                    self.finish_scanner(scanner);
                    return Ok(());
                }
            }
        }
    }

    // glue: D14.3 close scanner and immediately flush any buffered scan RPC trace spans
    fn finish_scanner(&mut self, mut scanner: KVScanner) {
        scanner.close();
        if let Some(collector) = self.trace_collector.take() {
            collector.flush();
        }
    }

    // go-l3: ADR-0008 client-go txnkv/txnsnapshot Scanner.Close
    pub fn close(&mut self) {
        self.current = None;
        if let Some(mut scanner) = self.scanner.take() {
            scanner.close();
        }
        if let Some(collector) = self.trace_collector.take() {
            collector.flush();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::driver::error::to_tidb_err;

    /// `KVTxn`'s valid state: a new transaction is valid; commit or rollback ends it; any
    /// later commit or rollback is `ErrInvalidTxn` (also after conversion) and leaves it
    /// ended.
    #[test]
    fn transaction_ends_once() {
        let invalid = |r: Result<(), TiKVError>| {
            let e = to_tidb_err(r.unwrap_err());
            assert!(tidb_kv::error::ErrInvalidTxn.equal(&e), "{e}");
        };
        // commit, then commit / rollback
        let mut valid = true;
        end_txn(&mut valid).unwrap();
        assert!(!valid);
        invalid(end_txn(&mut valid));
        invalid(end_txn(&mut valid));
        assert!(!valid);
        // rollback first
        let mut valid = true;
        end_txn(&mut valid).unwrap();
        invalid(end_txn(&mut valid));
        // TxnOptions: the scope defaults to empty (Begin then uses the global scope).
        let o = TxnOptions::default();
        assert!(o.txn_scope.is_empty() && o.start_ts.is_none());
        assert_eq!(GlobalTxnScope, "global");
    }

    /// `pdOracle.GetStaleTimestamp` over client-rust's last TSO (client-go
    /// oracle/oracles/pd.go:599-632): a cached TSO gives the stale ts without a PD request;
    /// `invalid prevSecond` is returned as is; with no last TSO (or a `stale_ts` that would
    /// wait for PD) the error is Go's and a TSO fetch is started to set the last ts.
    #[test]
    fn stale_timestamp_from_last_ts_like_client_go() {
        let fetches = std::cell::Cell::new(0);
        let fetch = || fetches.set(fetches.get() + 1);
        let ready = |r: tikv_client::Result<u64>| Some(std::future::ready(r));

        assert_eq!(
            stale_timestamp_from_last_ts(ready(Ok(7)), "global", fetch).unwrap(),
            7
        );
        assert_eq!(fetches.get(), 0);

        let err = stale_timestamp_from_last_ts(
            ready(Err(tikv_client::Error::StringError(
                "invalid prevSecond 5".to_owned(),
            ))),
            "global",
            fetch,
        )
        .unwrap_err();
        assert_eq!(err.to_string(), "invalid prevSecond 5");
        assert_eq!(fetches.get(), 0);

        let none: Option<std::future::Ready<tikv_client::Result<u64>>> = None;
        let err = stale_timestamp_from_last_ts(none, "global", fetch).unwrap_err();
        assert_eq!(
            err.to_string(),
            "get stale timestamp fail, txnScope: global"
        );
        assert_eq!(fetches.get(), 1);

        let pending = Some(std::future::pending::<tikv_client::Result<u64>>());
        let err = stale_timestamp_from_last_ts(pending, "global", fetch).unwrap_err();
        assert_eq!(
            err.to_string(),
            "get stale timestamp fail, txnScope: global"
        );
        assert_eq!(fetches.get(), 2);
    }

    /// The `_count` of `tidb_tikvclient_txn_cmd_duration_seconds{type, scope}`.
    fn txn_cmd_count(tp: &str, scope: &str) -> u64 {
        let series = format!(
            r#"tidb_tikvclient_txn_cmd_duration_seconds_count{{scope="{scope}",type="{tp}"}} "#
        );
        let text = tidb_metrics::gather_text();
        text.lines()
            .find_map(|l| l.strip_prefix(series.as_str()))
            .map_or(0, |v| v.parse().unwrap())
    }

    fn snapshot_options(internal: bool, tp: &str) -> parking_lot::Mutex<SnapshotOptions> {
        let mut o = SnapshotOptions::default();
        o.request_source.request_source_internal = internal;
        o.request_source.request_source_type = tp.to_owned();
        parking_lot::Mutex::new(o)
    }

    /// client-go `KVTxn.Commit` / `Rollback` observe a valid transaction's command once, in
    /// the scope of its request source (txn.go:753-760, 896, 945-949); an invalid
    /// transaction's `ErrInvalidTxn` is returned before the clock starts and is not observed.
    #[test]
    fn commit_and_rollback_observe_a_valid_transaction_once() {
        let commit_general = || txn_cmd_count("commit", "general");
        let rollback_internal = || txn_cmd_count("rollback", "internal");
        let (commits, rollbacks) = (commit_general(), rollback_internal());

        let user = snapshot_options(false, "Select");
        let mut valid = true;
        end_txn_observed(&mut valid, &user, TxnCmd::Commit).unwrap();
        assert!(!valid);
        assert_eq!(commit_general(), commits + 1);
        end_txn_observed(&mut valid, &user, TxnCmd::Commit).unwrap_err();
        assert_eq!(commit_general(), commits + 1);

        let internal = snapshot_options(true, "stats");
        let mut valid = true;
        end_txn_observed(&mut valid, &internal, TxnCmd::Rollback).unwrap();
        assert_eq!(rollback_internal(), rollbacks + 1);
        end_txn_observed(&mut valid, &internal, TxnCmd::Rollback).unwrap_err();
        assert_eq!(rollback_internal(), rollbacks + 1);
    }

    /// The deferred observation of `KVSnapshot.Get` / `batchGetKeysByRegions` runs on an
    /// early error return too, and reads the scope when it runs: a request source with no
    /// type is `unknown`, so not internal (client-go `IsRequestSourceInternal`).
    #[test]
    fn txn_cmd_observer_observes_on_error_return_with_the_scope_at_return() {
        let get_general = || txn_cmd_count("get", "general");
        let batch_get_internal = || txn_cmd_count("batch_get", "internal");
        let (gets, batch_gets) = (get_general(), batch_get_internal());

        let opts = snapshot_options(true, "");
        let read = |opts: &parking_lot::Mutex<SnapshotOptions>, cmd| -> Result<(), TiKVError> {
            let _observe = TxnCmdObserver::start(opts, cmd);
            Err(TiKVError::NotExist)?;
            Ok(())
        };
        read(&opts, TxnCmd::Get).unwrap_err();
        assert_eq!(get_general(), gets + 1);

        opts.lock().request_source.request_source_type = "stats".to_owned();
        read(&opts, TxnCmd::BatchGet).unwrap_err();
        assert_eq!(batch_get_internal(), batch_gets + 1);
    }

    #[test]
    fn tikv_store_cancel_maps_all_five_signals() {
        use tidb_memory::sqlkiller::{
            MaxExecTimeExceeded, QueryInterrupted, QueryMemoryExceeded, RunawayQueryExceeded,
            ServerMemoryExceeded,
        };
        let cases = [
            (
                QueryInterrupted,
                "[tikv:1317]Query execution was interrupted",
            ),
            (
                MaxExecTimeExceeded,
                "[executor:3024]Query execution was interrupted, maximum statement execution time exceeded",
            ),
            (
                QueryMemoryExceeded,
                "[executor:8175]Your query has been cancelled due to exceeding the allowed memory limit for a single SQL query. Please try narrowing your query scope or increase the tidb_mem_quota_query limit and try again.[conn=-1]",
            ),
            (
                ServerMemoryExceeded,
                "[executor:8176]Your query has been cancelled due to exceeding the allowed memory limit for the tidb-server instance and this query is currently using the most memory. Please try narrowing your query scope or increase the tidb_server_memory_limit and try again.[conn=-1]",
            ),
            (
                RunawayQueryExceeded,
                "[executor:8253]Query execution was interrupted, identified as runaway query [exceed tidb side]",
            ),
        ];
        for (sig, exp) in cases {
            let err =
                crate::driver::error::to_tidb_err(TiKVError::Plain(store_signal_to_error(sig)));
            assert_eq!(err.to_string(), exp, "signal {sig}");
        }
    }

    #[test]
    fn safepoint_cache_visibility_errors_map_via_to_tidb_err() {
        use std::time::Instant;
        let cache = SafePointCache::new();
        let sp = (1_700_000_060_000_u64 << 18) + 1;
        cache.update(sp, Instant::now());
        let err = cache
            .check_visibility(sp - 10)
            .map_err(TiKVError::Plain)
            .unwrap_err();
        let tidb_err = to_tidb_err(err);
        assert_eq!(tidb_err.code(), tidb_base::errno::ErrGCTooEarly as isize);

        cache.update(10, Instant::now() - Duration::from_secs(100));
        let timeout_err = to_tidb_err(
            cache
                .check_visibility(20)
                .map_err(TiKVError::Plain)
                .unwrap_err(),
        );
        assert_eq!(
            timeout_err.code(),
            tidb_base::errno::ErrPDServerTimeout as isize
        );
    }

    #[test]
    fn check_supported_allows_supported_replica_reads_and_rejects_learner_with_1235() {
        use super::super::options::get_tikv_replica_read_type;
        use tidb_kv::option::*;

        let mut opts = SnapshotOptions::default();
        for rr in [
            ReplicaReadLeader,
            ReplicaReadFollower,
            ReplicaReadMixed,
            ReplicaReadClosest,
            ReplicaReadClosestAdaptive,
            ReplicaReadPreferLeader,
        ] {
            opts.replica_read_type = get_tikv_replica_read_type(rr);
            for point_read in [true, false] {
                assert!(
                    KVSnapshot::check_options_supported(&opts, point_read).is_ok(),
                    "{rr:?} must be accepted"
                );
            }
        }

        opts.replica_read_type = get_tikv_replica_read_type(ReplicaReadLearner);
        // A stale `Get` / `BatchGet` is a Mixed read in client-go
        // (`EnableStaleWithMixedReplicaRead`, snapshot.go:627, :821): not refused. A stale
        // scan keeps the learner read type (scan.go:245) and is refused like a plain read.
        opts.is_staleness = true;
        assert!(KVSnapshot::check_options_supported(&opts, true).is_ok());
        assert!(KVSnapshot::check_options_supported(&opts, false).is_err());
        opts.is_staleness = false;
        assert!(KVSnapshot::check_options_supported(&opts, false).is_err());
        let err = KVSnapshot::check_options_supported(&opts, true)
            .expect_err("learner replica read must be rejected");
        let tidb_err = to_tidb_err(err);
        assert_eq!(
            tidb_err.code(),
            tidb_base::errno::ErrNotSupportedYet as isize,
        );
        assert!(
            tidb_base::blocked::blocked_by(&tidb_err).is_none(),
            "must be an authoritative 1235, not a fallback blocked-by stub"
        );
        assert!(
            tidb_err
                .to_string()
                .contains("tidb_replica_read='learner' ('learner' is not supported)"),
            "{tidb_err}"
        );
    }

    #[test]
    fn snapshot_options_forward_to_transaction_options_and_scale_backoff_weight() {
        let defaults = SnapshotOptions::default();
        let default_budget = Backoff::time_budget(40_000);
        let expected_default = TransactionOptions::new_optimistic()
            .read_only()
            .retry_options(RetryOptions::new(default_budget.clone(), default_budget));
        assert_eq!(KVSnapshot::transaction_options(&defaults), expected_default);

        let labels = vec![metapb::StoreLabel {
            key: "zone".to_owned(),
            value: "z1".to_owned(),
        }];
        let weighted = SnapshotOptions {
            priority: Priority::High,
            request_source: RequestSource {
                request_source_internal: true,
                request_source_type: tidb_kv::option::InternalTxnMeta.to_owned(),
                explicit_request_source_type: String::new(),
            },
            not_fill_cache: true,
            replica_read_type: StoreReplicaReadType::Mixed,
            match_store_labels: labels.clone(),
            task_id: 9001,
            resource_group_tag: b"meta-tag".to_vec(),
            resource_group_name: "rg_sys".to_owned(),
            read_timeout: Duration::from_millis(1200),
            vars: Variables {
                backoff_weight: 3,
                ..Default::default()
            },
            ..Default::default()
        };
        let weighted_budget = Backoff::time_budget(60_000);
        let expected_weighted = TransactionOptions::new_optimistic()
            .read_only()
            .retry_options(RetryOptions::new(weighted_budget.clone(), weighted_budget))
            .priority(Some(kvrpcpb::CommandPri::High))
            .request_source(Some("internal_others".to_owned()))
            .not_fill_cache(true)
            .task_id(9001)
            .resource_group_tag(b"meta-tag".to_vec())
            .resource_group_name("rg_sys")
            .replica_read(tikv_client::ReplicaRead::mixed().with_match_labels(labels))
            .read_timeout(Some(Duration::from_millis(1200)));
        assert_eq!(
            KVSnapshot::transaction_options(&weighted),
            expected_weighted
        );

        let weight_one = SnapshotOptions {
            vars: Variables {
                backoff_weight: 1,
                ..Default::default()
            },
            ..Default::default()
        };
        let budget_20s = Backoff::time_budget(20_000);
        assert_eq!(
            KVSnapshot::transaction_options(&weight_one),
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(RetryOptions::new(budget_20s.clone(), budget_20s))
        );
    }

    /// `SetIsStalenessReadOnly(true)` makes `Get` / `BatchGet` stale reads (client-go
    /// `snapshot.go:627`, `:821` `EnableStaleWithMixedReplicaRead`): the option reaches the
    /// client-rust snapshot instead of being recorded and ignored. The scanner never sends a
    /// stale read (client-go `scan.go`), which client-rust's scanner keeps.
    #[test]
    fn staleness_read_only_reaches_the_client_rust_snapshot() {
        let budget = Backoff::time_budget(40_000);
        let plain = TransactionOptions::new_optimistic()
            .read_only()
            .retry_options(RetryOptions::new(budget.clone(), budget));
        let stale = SnapshotOptions {
            is_staleness: true,
            ..Default::default()
        };
        assert_eq!(
            KVSnapshot::transaction_options(&stale),
            plain.clone().stale_read(true)
        );
        assert_eq!(
            KVSnapshot::transaction_options(&SnapshotOptions::default()),
            plain
        );
    }

    #[test]
    fn snapshot_options_resource_group_tagger_and_static_tag_precedence() {
        use tidb_kv::key::{Handle, IntHandle};
        use tidb_tablecodec::tablecodec::{encode_index_seek_key, encode_row_key_with_handle};

        let mut builder = tidb_kv::copr::new_resource_group_tag_builder();
        builder
            .set_sql_digest(Some(vec![0x11; 32]))
            .set_plan_digest(Some(vec![0x22; 32]));
        let builder = Arc::new(builder);

        let row_key = encode_row_key_with_handle(110, &Handle::Int(IntHandle(7))).0;
        let idx_key = encode_index_seek_key(110, 2, b"k").0;

        let mut opts = SnapshotOptions {
            resource_group_tagger: Some(Arc::clone(&builder)),
            ..Default::default()
        };
        let row_tag = KVSnapshot::resolve_resource_group_tag(&opts, &row_key);
        let idx_tag = KVSnapshot::resolve_resource_group_tag(&opts, &idx_key);
        assert_eq!(
            row_tag,
            crate::util::resourcegrouptag::encode_tag_with_key(&builder, &row_key)
        );
        assert_eq!(
            idx_tag,
            crate::util::resourcegrouptag::encode_tag_with_key(&builder, &idx_key)
        );
        assert_ne!(
            row_tag, idx_tag,
            "row and index keys carry different labels"
        );

        let default_budget = Backoff::time_budget(40_000);
        assert_eq!(
            KVSnapshot::transaction_options_for_key(&opts, &row_key),
            TransactionOptions::new_optimistic()
                .read_only()
                .retry_options(RetryOptions::new(default_budget.clone(), default_budget))
                .resource_group_tag(row_tag.clone())
        );

        // Explicit static ResourceGroupTag overrides ResourceGroupTagger (client-go snapshot.go:811).
        opts.resource_group_tag = b"explicit-tag".to_vec();
        assert_eq!(
            KVSnapshot::resolve_resource_group_tag(&opts, &row_key),
            b"explicit-tag"
        );
        // Clearing static tag falls back to the dynamic tagger.
        opts.resource_group_tag.clear();
        assert_eq!(
            KVSnapshot::resolve_resource_group_tag(&opts, &row_key),
            row_tag
        );
    }

    #[test]
    fn kv_snapshot_get_future_stays_within_jemalloc_tcache_budget() {
        // jemalloc's default tcache_max is 32 KiB. Futures larger than 32 KiB bypass the
        // thread-local cache on every `Box::pin` (`Snapshot::get` / `BatchGet`), hitting the
        // central arena lock and regressing single-thread point-select latency. Cap at 16 KiB
        // to leave ample headroom and catch accidental async-wrapper size multiplication early.
        const MAX_FUTURE_BYTES: usize = 16 * 1024;

        fn future_size_get<'a, F, Fut>(_: F) -> usize
        where
            F: FnOnce(&'a KVSnapshot, &'a Context, &'a [u8], &'a [GetOption]) -> Fut,
            Fut: std::future::Future,
        {
            std::mem::size_of::<Fut>()
        }

        fn future_size_batch_get<'a, F, Fut>(_: F) -> usize
        where
            F: FnOnce(&'a KVSnapshot, &'a Context, &'a [Vec<u8>], &'a [BatchGetOption]) -> Fut,
            Fut: std::future::Future,
        {
            std::mem::size_of::<Fut>()
        }

        let get_bytes = future_size_get(|snap, ctx, k, opts| snap.get(ctx, k, opts));
        let batch_get_bytes =
            future_size_batch_get(|snap, ctx, keys, opts| snap.batch_get(ctx, keys, opts));

        assert!(
            get_bytes <= MAX_FUTURE_BYTES,
            "KVSnapshot::get future is {get_bytes} bytes, exceeding {MAX_FUTURE_BYTES} B guardrail \
             (jemalloc tcache_max is 32 KiB)"
        );
        assert!(
            batch_get_bytes <= MAX_FUTURE_BYTES,
            "KVSnapshot::batch_get future is {batch_get_bytes} bytes, exceeding {MAX_FUTURE_BYTES} B \
             guardrail (jemalloc tcache_max is 32 KiB)"
        );
    }

    #[test]
    fn source_stmt_from_ctx_maps_trace_info() {
        assert_eq!(source_stmt_from_ctx(&Context::background()), None);
        let ctx = Context::background().with_trace_info(Some(tidb_kv::TraceInfo {
            connection_id: 42,
            session_alias: "sess_a".to_owned(),
        }));
        assert_eq!(
            source_stmt_from_ctx(&ctx),
            Some(tikv_client::SourceStmtInfo {
                connection_id: 42,
                session_alias: "sess_a".to_owned(),
            })
        );
    }
}
