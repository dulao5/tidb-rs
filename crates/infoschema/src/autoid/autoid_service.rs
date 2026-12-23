//! go-file: pkg/meta/autoid/autoid_service.go
//!
//! Read-only (`N == 0` peek) client for Go TiDB's `AUTO_ID_CACHE = 1` single-point auto-ID
//! service (`pkg/meta/autoid/autoid_service.go`).
//!
//! `tidb-infoschema` sits at N0 rank 9 and must stay free of `etcd-client` and `tonic`.
//! Transport details are inverted behind [`AutoIDLeaderDiscover`], [`AutoIDRpcDialer`], and
//! [`AutoIDRpcClient`], with concrete implementations wired from `tidb-store` (`TonicAutoIDDialer`)
//! and `tidb-domain` (`EtcdBackend` adapter). Write-side allocation (`N > 0`) and rebase RPCs are
//! rejected / excluded (`X`) on read-only `tidb-rs` nodes.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

use futures::future::BoxFuture;
use parking_lot::Mutex;
use tidb_base::dbterror::ClassAutoid;
use tidb_base::gofmt::Arg;
use tidb_base::{Error, errno, errors};
use tokio::sync::RwLock as AsyncRwLock;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{Allocator, AllocatorType, AutoIncrementType};

/// Etcd leader-election prefix watched by Go TiDB's `autoid_service`
/// (`pkg/meta/autoid/autoid_service.go:65`, `pkg/autoid_service/autoid.go:48`).
pub const AUTO_ID_LEADER_PATH: &str = "tidb/autoid/leader";

/// API v1 `NullspaceID` (`client-go/v2/internal/apicodec/codec.go:28`).
///
/// Go TiDB's `Service.AllocAutoID` (`pkg/autoid_service/autoid.go:422-426`) validates
/// `req.KeyspaceID == uint32(s.store.GetCodec().GetKeyspaceID())`, which equals `0xffff_ffff`
/// on classic API v1 clusters.
pub const NULLSPACE_ID: u32 = 0xffff_ffff;

/// Default upper bound for [`SinglePointAlloc::next_global_auto_id`] so a cluster with no
/// Go TiDB `autoid_service` leader (or an unreachable leader) fails cleanly instead of hanging
/// the SQL session indefinitely.
pub const DEFAULT_NEXT_GLOBAL_AUTO_ID_TIMEOUT: Duration = Duration::from_secs(10);

const BACKOFF_MIN: Duration = Duration::from_millis(200);
const BACKOFF_MAX: Duration = Duration::from_secs(5);
const MIN_INCREMENT: i64 = 1;
const MAX_INCREMENT: i64 = 65535;
const DELAYED_CLOSE_WAIT: Duration = Duration::from_millis(200);

/// Wire-neutral request corresponding to `kvproto/proto/autoid.proto` `AutoIDRequest`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AutoIDRequest {
    pub db_id: i64,
    pub tbl_id: i64,
    pub is_unsigned: bool,
    pub n: u64,
    pub increment: i64,
    pub offset: i64,
    pub keyspace_id: u32,
}

/// Wire-neutral response corresponding to `kvproto/proto/autoid.proto` `AutoIDResponse`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AutoIDResponse {
    pub min: i64,
    pub max: i64,
    pub errmsg: Vec<u8>,
}

/// Classification of [`AutoIDRpcClient::alloc_auto_id`] errors mirroring Go
/// `singlePointAlloc.Alloc` (`pkg/meta/autoid/autoid_service.go:160-176`).
#[derive(Debug)]
pub enum AutoIDRpcError {
    /// Transport / gRPC status error (`strings.Contains(err.Error(), "rpc error")` in Go);
    /// triggers `resetConn(ver, err)` + `backoffer.Backoff` + retry while within deadline.
    Rpc(Error),
    /// Per-attempt RPC deadline expiry (for example, a blackholed / network-partitioned leader
    /// whose TCP socket stays open without replying); resets the cached connection via
    /// `resetConn(ver, err)` so the next query re-discovers the leader from etcd, then returns.
    DeadlineExceeded(Error),
    /// Explicit external cancellation (e.g. `KILL QUERY`); returns immediately without resetting
    /// the cached connection.
    Cancelled(Error),
    /// Non-RPC local error; returns immediately without retry.
    Other(Error),
}

impl AutoIDRpcError {
    // glue: unwrap inner tidb_base::Error
    pub fn into_error(self) -> Error {
        match self {
            Self::Rpc(e) | Self::DeadlineExceeded(e) | Self::Cancelled(e) | Self::Other(e) => e,
        }
    }
}

/// Inverted etcd discovery port for [`ClientDiscover`] (`clientv3.WithFirstCreate()`).
pub trait AutoIDLeaderDiscover: Send + Sync {
    /// Reads the oldest-created value under `key` (Go `etcdCli.Get(ctx, key, WithFirstCreate()...)`).
    /// Returns `Ok(None)` when no leader key exists in etcd yet.
    // glue: inverted etcd WithFirstCreate lookup for ClientDiscover.GetClient
    fn get_first_create<'a>(
        &'a self,
        key: &'a str,
        timeout: Duration,
    ) -> BoxFuture<'a, Result<Option<String>, Error>>;
}

/// Inverted gRPC client port for `autoid.AutoIDAlloc/AllocAutoID`.
pub trait AutoIDRpcClient: Send + Sync {
    /// Invokes `AllocAutoID` unary RPC on the connected leader.
    // glue: inverted gRPC AutoIDAllocClient.AllocAutoID
    fn alloc_auto_id<'a>(
        &'a self,
        req: AutoIDRequest,
        timeout: Duration,
    ) -> BoxFuture<'a, Result<AutoIDResponse, AutoIDRpcError>>;

    /// Optional explicit close hook called after [`ClientDiscover::reset_conn`].
    // glue: optional delayed grpc.ClientConn.Close hook
    fn close(&self) {}
}

/// Inverted gRPC dialer port constructing an [`AutoIDRpcClient`] for a discovered leader address.
pub trait AutoIDRpcDialer: Send + Sync {
    /// Creates a reusable client targeting `addr` (e.g. `"127.0.0.1:10080"`).
    // glue: inverted grpc.NewClient + autoid.NewAutoIDAllocClient
    fn dial(&self, addr: &str) -> Result<Arc<dyn AutoIDRpcClient>, Error>;
}

/// Exponential backoff matching Go `backoffer` (`pkg/meta/autoid/autoid_service.go:188-222`):
/// starts at 200ms and doubles on each call (`400ms, 800ms, 1.6s, 3.2s, 5s, 5s, ...`).
#[derive(Clone, Debug, Default)]
pub struct Backoffer {
    duration: Duration,
}

impl Backoffer {
    /// Creates a zero-initialized [`Backoffer`] (first [`Self::backoff`] sleeps `400ms`).
    // glue: zero-value Go var bo backoffer
    pub fn new() -> Self {
        Self {
            duration: Duration::ZERO,
        }
    }

    /// Resets the backoff base duration to 200ms.
    // go: backoffer.Reset L1
    pub fn reset(&mut self) {
        self.duration = BACKOFF_MIN;
    }

    /// Returns the next backoff step duration (updating internal state identically to Go).
    // glue: pure step helper for backoffer.Backoff
    fn next_duration(&mut self) -> Duration {
        if self.duration.is_zero() {
            self.duration = BACKOFF_MIN;
        }
        self.duration = (self.duration * 2).min(BACKOFF_MAX);
        self.duration
    }

    /// Sleeps for the current backoff duration, returning early if `deadline` expires or
    /// `cancel` is triggered.
    // go: backoffer.Backoff L1
    pub async fn backoff(
        &mut self,
        deadline: Option<Instant>,
        cancel: Option<&CancellationToken>,
    ) -> Result<(), Error> {
        let wait = self.next_duration();
        if let Some(tok) = cancel
            && tok.is_cancelled()
        {
            return Err(errors::new("context canceled"));
        }
        if let Some(dl) = deadline {
            let now = Instant::now();
            if now >= dl {
                return Err(errors::new("context deadline exceeded"));
            }
            let sleep_until = now + wait;
            if sleep_until >= dl {
                match cancel {
                    Some(tok) => {
                        tokio::select! {
                            _ = tok.cancelled() => return Err(errors::new("context canceled")),
                            _ = tokio::time::sleep_until(dl) => {
                                return Err(errors::new("context deadline exceeded"));
                            }
                        }
                    }
                    None => {
                        tokio::time::sleep_until(dl).await;
                        return Err(errors::new("context deadline exceeded"));
                    }
                }
            }
        }
        match cancel {
            Some(tok) => {
                tokio::select! {
                    _ = tok.cancelled() => Err(errors::new("context canceled")),
                    _ = tokio::time::sleep(wait) => Ok(()),
                }
            }
            None => {
                tokio::time::sleep(wait).await;
                Ok(())
            }
        }
    }
}

/// Discovers the Go TiDB `autoid_service` leader from etcd (`tidb/autoid/leader`) and caches a
/// reusable gRPC client with atomic-version CAS connection reset on leader switches.
pub struct ClientDiscover {
    discover: Arc<dyn AutoIDLeaderDiscover>,
    dialer: Arc<dyn AutoIDRpcDialer>,
    client: AsyncRwLock<Option<Arc<dyn AutoIDRpcClient>>>,
    version: AtomicU64,
    request_timeout: Duration,
}

/// NewClientDiscover creates a [`ClientDiscover`] object (`pkg/meta/autoid/autoid_service.go:69`).
// go: NewClientDiscover L2 (takes inverted AutoIDLeaderDiscover + AutoIDRpcDialer traits for N0 rank 9)
pub fn new_client_discover(
    discover: Arc<dyn AutoIDLeaderDiscover>,
    dialer: Arc<dyn AutoIDRpcDialer>,
) -> ClientDiscover {
    ClientDiscover {
        discover,
        dialer,
        client: AsyncRwLock::new(None),
        version: AtomicU64::new(0),
        request_timeout: DEFAULT_NEXT_GLOBAL_AUTO_ID_TIMEOUT,
    }
}

impl ClientDiscover {
    /// Overrides the bounded timeout applied by [`SinglePointAlloc::next_global_auto_id`].
    // glue: configurable timeout builder for tests and callers
    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Returns the bounded timeout used by [`SinglePointAlloc::next_global_auto_id`].
    // glue: timeout accessor
    pub fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    /// Returns the current connection reset version counter (for testing and diagnostics).
    // glue: atomic version accessor
    pub fn version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }

    /// Gets or creates the cached [`AutoIDRpcClient`] connected to the current `autoid_service`
    /// leader, returning `(client, version)` for CAS-guarded [`Self::reset_conn_versioned`].
    // go: ClientDiscover.GetClient L2 (async over AutoIDLeaderDiscover + AutoIDRpcDialer; bounded by deadline/cancel)
    pub async fn get_client(
        &self,
        deadline: Option<Instant>,
        cancel: Option<&CancellationToken>,
    ) -> Result<(Arc<dyn AutoIDRpcClient>, u64), Error> {
        {
            let guard = self.client.read().await;
            if let Some(cli) = guard.as_ref() {
                return Ok((Arc::clone(cli), self.version.load(Ordering::Acquire)));
            }
        }

        let mut guard = self.client.write().await;
        if let Some(cli) = guard.as_ref() {
            return Ok((Arc::clone(cli), self.version.load(Ordering::Acquire)));
        }

        let mut bo = Backoffer::new();
        loop {
            if let Some(tok) = cancel
                && tok.is_cancelled()
            {
                return Err(errors::new("context canceled"));
            }
            let step_timeout = match remaining_until(deadline) {
                Ok(rem) => rem,
                Err(_) => {
                    return Err(errors::new(
                        "context deadline exceeded: autoid service leader not found",
                    ));
                }
            };

            let addr_opt = self
                .discover
                .get_first_create(AUTO_ID_LEADER_PATH, step_timeout)
                .await?;
            let Some(addr) = addr_opt else {
                // If the key is not found, the autoid service leader is not elected yet (or no
                // Go TiDB node exists in the cluster). Back off and retry until deadline/cancel.
                if let Err(err) = bo.backoff(deadline, cancel).await {
                    return Err(errors::new(format!(
                        "{err}: autoid service leader not found"
                    )));
                }
                continue;
            };

            tidb_base::log_info!(
                "connect to leader",
                "category" => "autoid client",
                "addr" => addr.as_str(),
            );
            let cli = self.dialer.dial(&addr)?;
            *guard = Some(Arc::clone(&cli));
            return Ok((cli, self.version.load(Ordering::Acquire)));
        }
    }

    /// Resets the cached connection only if `self.version` still equals `version`, preventing
    /// concurrent RPC failures on the same stale connection from resetting a freshly redialed one.
    // go: ClientDiscover.resetConn L1
    pub async fn reset_conn_versioned(&self, version: u64, reason: Option<&Error>) {
        if self
            .version
            .compare_exchange(
                version,
                version.wrapping_add(1),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return;
        }
        self.reset_conn(reason).await;
    }

    /// Drops the cached [`AutoIDRpcClient`] so the next [`Self::get_client`] re-queries etcd
    /// and dials the current leader; closes the previous client after a short grace window so
    /// concurrent in-flight callers can drain.
    // go: ClientDiscover.ResetConn L2 (async lock over AutoIDRpcClient; ResetAutoIDConnCounter metric omitted)
    pub async fn reset_conn(&self, reason: Option<&Error>) {
        if let Some(err) = reason {
            tidb_base::log_info!(
                "reset grpc connection",
                "category" => "autoid client",
                "reason" => err,
            );
        }

        let old_cli = {
            let mut guard = self.client.write().await;
            guard.take()
        };

        if let Some(old_cli) = old_cli {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    tokio::time::sleep(DELAYED_CLOSE_WAIT).await;
                    old_cli.close();
                });
            } else {
                old_cli.close();
            }
        }
    }
}

/// `singlePointAlloc` for `AUTO_ID_CACHE = 1` tables (`pkg/meta/autoid/autoid_service.go:39`).
///
/// On read-only `tidb-rs` nodes, only `N == 0` peek queries (`SHOW CREATE TABLE`,
/// `SHOW TABLE ... NEXT_ROW_ID`) are permitted; any `N > 0` write allocation is rejected.
pub struct SinglePointAlloc {
    ids: Mutex<(i64, i64)>,
    last_allocated: AtomicI64,
    is_unsigned: bool,
    keyspace_id: u32,
    client_discover: Option<Arc<ClientDiscover>>,
}

impl SinglePointAlloc {
    // glue: field constructor called by autoid::new_single_point_alloc
    pub(crate) fn new(
        db_id: i64,
        tbl_id: i64,
        is_unsigned: bool,
        keyspace_id: u32,
        client_discover: Option<Arc<ClientDiscover>>,
    ) -> Self {
        Self {
            ids: Mutex::new((db_id, tbl_id)),
            last_allocated: AtomicI64::new(0),
            is_unsigned,
            keyspace_id,
            client_discover,
        }
    }

    /// Read-only `Alloc` entry point (`pkg/meta/autoid/autoid_service.go:134`):
    /// permits only `n == 0` (peek current allocated upper bound) and rejects `n > 0` write
    /// allocations on read-only nodes.
    // go: singlePointAlloc.Alloc L2 (read-only node: only n == 0 peek permitted; n > 0 rejected)
    pub async fn alloc(
        &self,
        n: u64,
        increment: i64,
        offset: i64,
        deadline: Option<Instant>,
        cancel: Option<&CancellationToken>,
    ) -> Result<(i64, i64), Error> {
        if n != 0 {
            return Err(errors::new(
                "singlePointAlloc.Alloc with n > 0 is not supported on read-only node",
            ));
        }
        if !valid_increment_and_offset(increment, offset) {
            return Err(err_invalid_increment_and_offset(increment, offset));
        }
        let Some(cd) = &self.client_discover else {
            return Err(errors::new("autoid service client is not configured"));
        };

        let mut bo = Backoffer::new();
        loop {
            let (cli, ver) = cd.get_client(deadline, cancel).await?;
            let step_timeout = remaining_until(deadline)?;
            let (db_id, tbl_id) = *self.ids.lock();
            let req = AutoIDRequest {
                db_id,
                tbl_id,
                is_unsigned: self.is_unsigned,
                n,
                increment,
                offset,
                keyspace_id: self.keyspace_id,
            };

            match cli.alloc_auto_id(req, step_timeout).await {
                Ok(resp) => {
                    bo.reset();
                    if !resp.errmsg.is_empty() {
                        return Err(errors::new(
                            String::from_utf8_lossy(&resp.errmsg).into_owned(),
                        ));
                    }
                    self.last_allocated.store(resp.min, Ordering::Relaxed);
                    return Ok((resp.min, resp.max));
                }
                Err(AutoIDRpcError::Cancelled(err)) => {
                    return Err(err);
                }
                Err(AutoIDRpcError::DeadlineExceeded(err)) => {
                    // An in-flight RPC attempt exhausted the entire remaining budget (e.g. a
                    // network-partitioned / blackholed leader whose TCP connection stays open).
                    // Reset the cached connection so the next query re-queries etcd instead of
                    // staying pinned to the stalled peer forever.
                    cd.reset_conn_versioned(ver, Some(&err)).await;
                    return Err(err);
                }
                Err(AutoIDRpcError::Rpc(err)) => {
                    if let Some(tok) = cancel
                        && tok.is_cancelled()
                    {
                        return Err(errors::new("context canceled"));
                    }
                    cd.reset_conn_versioned(ver, Some(&err)).await;
                    if let Some(dl) = deadline
                        && Instant::now() >= dl
                    {
                        return Err(errors::new(format!("context deadline exceeded: {err}")));
                    }
                    if let Err(bo_err) = bo.backoff(deadline, cancel).await {
                        return Err(errors::new(format!("{bo_err}: {err}")));
                    }
                }
                Err(AutoIDRpcError::Other(err)) => {
                    return Err(err);
                }
            }
        }
    }
}

impl Allocator for SinglePointAlloc {
    // go: singlePointAlloc.Base L1
    fn base(&self) -> i64 {
        self.last_allocated.load(Ordering::Relaxed)
    }

    // go: singlePointAlloc.End L1
    fn end(&self) -> i64 {
        self.last_allocated.load(Ordering::Relaxed)
    }

    // go: singlePointAlloc.GetType L1
    fn get_type(&self) -> AllocatorType {
        AutoIncrementType
    }

    /// NextGlobalAutoID queries the `autoid_service` leader with `N = 0` and returns `max + 1`.
    // go: singlePointAlloc.NextGlobalAutoID L2 (bounds RPC wait to ClientDiscover.request_timeout)
    fn next_global_auto_id(&self) -> BoxFuture<'_, Result<i64, Error>> {
        Box::pin(async move {
            let timeout = self
                .client_discover
                .as_ref()
                .map_or(DEFAULT_NEXT_GLOBAL_AUTO_ID_TIMEOUT, |cd| {
                    cd.request_timeout()
                });
            let deadline = Some(Instant::now() + timeout);
            let (_, maxv) = self.alloc(0, 1, 1, deadline, None).await?;
            Ok(maxv.wrapping_add(1))
        })
    }

    // go: singlePointAlloc.Transfer L2 (read-only node: KV CopyTo/Rebase runs on Go TiDB DDL owner, X)
    fn transfer(&self, database_id: i64, table_id: i64) -> Result<(), Error> {
        let mut ids = self.ids.lock();
        if ids.0 == database_id && ids.1 == table_id {
            return Ok(());
        }
        *ids = (database_id, table_id);
        Ok(())
    }
}

// glue: computes remaining duration before an optional deadline
fn remaining_until(deadline: Option<Instant>) -> Result<Duration, Error> {
    let Some(dl) = deadline else {
        return Ok(DEFAULT_NEXT_GLOBAL_AUTO_ID_TIMEOUT);
    };
    let now = Instant::now();
    if now >= dl {
        return Err(errors::new("context deadline exceeded"));
    }
    Ok(dl.saturating_duration_since(now))
}

// glue: matches pkg/meta/autoid/autoid.go validIncrementAndOffset
fn valid_increment_and_offset(increment: i64, offset: i64) -> bool {
    (MIN_INCREMENT..=MAX_INCREMENT).contains(&increment)
        && (MIN_INCREMENT..=MAX_INCREMENT).contains(&offset)
}

// glue: matches pkg/meta/autoid/errors.go errInvalidIncrementAndOffset
fn err_invalid_increment_and_offset(increment: i64, offset: i64) -> Error {
    ClassAutoid
        .new_std(errno::ErrInvalidIncrementAndOffset)
        .gen_with_stack_by_args(vec![Arg::from(increment), Arg::from(offset)])
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;

    struct MockDiscover {
        addr: Mutex<Option<String>>,
        calls: AtomicUsize,
    }

    impl MockDiscover {
        fn new(addr: Option<&str>) -> Self {
            Self {
                addr: Mutex::new(addr.map(str::to_owned)),
                calls: AtomicUsize::new(0),
            }
        }

        fn set_addr(&self, addr: Option<&str>) {
            *self.addr.lock() = addr.map(str::to_owned);
        }
    }

    impl AutoIDLeaderDiscover for MockDiscover {
        fn get_first_create<'a>(
            &'a self,
            key: &'a str,
            _timeout: Duration,
        ) -> BoxFuture<'a, Result<Option<String>, Error>> {
            assert_eq!(key, AUTO_ID_LEADER_PATH);
            self.calls.fetch_add(1, Ordering::SeqCst);
            let out = self.addr.lock().clone();
            Box::pin(async move { Ok(out) })
        }
    }

    type MockBehavior =
        Arc<dyn Fn(&str, AutoIDRequest) -> Result<AutoIDResponse, AutoIDRpcError> + Send + Sync>;

    struct MockClient {
        addr: String,
        behavior: MockBehavior,
        closed: AtomicUsize,
    }

    impl AutoIDRpcClient for MockClient {
        fn alloc_auto_id<'a>(
            &'a self,
            req: AutoIDRequest,
            _timeout: Duration,
        ) -> BoxFuture<'a, Result<AutoIDResponse, AutoIDRpcError>> {
            let res = (self.behavior)(&self.addr, req);
            Box::pin(async move { res })
        }

        fn close(&self) {
            self.closed.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct MockDialer {
        dials: Mutex<Vec<String>>,
        behavior: MockBehavior,
    }

    impl AutoIDRpcDialer for MockDialer {
        fn dial(&self, addr: &str) -> Result<Arc<dyn AutoIDRpcClient>, Error> {
            self.dials.lock().push(addr.to_owned());
            Ok(Arc::new(MockClient {
                addr: addr.to_owned(),
                behavior: Arc::clone(&self.behavior),
                closed: AtomicUsize::new(0),
            }))
        }
    }

    #[test]
    fn backoffer_cadence_matches_go() {
        let mut bo = Backoffer::new();
        assert_eq!(bo.next_duration(), Duration::from_millis(400));
        assert_eq!(bo.next_duration(), Duration::from_millis(800));
        assert_eq!(bo.next_duration(), Duration::from_millis(1600));
        assert_eq!(bo.next_duration(), Duration::from_millis(3200));
        assert_eq!(bo.next_duration(), Duration::from_millis(5000));
        assert_eq!(bo.next_duration(), Duration::from_millis(5000));
        bo.reset();
        assert_eq!(bo.next_duration(), Duration::from_millis(400));
    }

    #[tokio::test]
    async fn single_point_alloc_rejects_write_n_gt_zero() {
        let alloc = SinglePointAlloc::new(1, 2, false, NULLSPACE_ID, None);
        let err = alloc.alloc(1, 1, 1, None, None).await.unwrap_err();
        assert!(
            err.to_string().contains("n > 0 is not supported"),
            "unexpected err: {err}"
        );

        let err_bad_inc = alloc.alloc(0, 0, 1, None, None).await.unwrap_err();
        assert!(
            err_bad_inc.to_string().contains("Invalid"),
            "unexpected err: {err_bad_inc}"
        );
    }

    #[tokio::test]
    async fn single_point_alloc_reuses_connection_and_peeks_next_id() {
        let discover = Arc::new(MockDiscover::new(Some("10.0.0.1:10080")));
        let seen_reqs = Arc::new(Mutex::new(Vec::<AutoIDRequest>::new()));
        let seen_for_cb = Arc::clone(&seen_reqs);
        let dialer = Arc::new(MockDialer {
            dials: Mutex::new(Vec::new()),
            behavior: Arc::new(move |_addr, req| {
                seen_for_cb.lock().push(req);
                Ok(AutoIDResponse {
                    min: 41,
                    max: 41,
                    errmsg: Vec::new(),
                })
            }),
        });
        let cd = Arc::new(new_client_discover(
            Arc::clone(&discover) as Arc<dyn AutoIDLeaderDiscover>,
            Arc::clone(&dialer) as Arc<dyn AutoIDRpcDialer>,
        ));
        let alloc = SinglePointAlloc::new(10, 20, true, NULLSPACE_ID, Some(cd));

        assert_eq!(alloc.next_global_auto_id().await.unwrap(), 42);
        assert_eq!(alloc.next_global_auto_id().await.unwrap(), 42);
        assert_eq!(alloc.base(), 41);
        assert_eq!(alloc.end(), 41);

        // Connection is discovered and dialed once, then reused across calls.
        assert_eq!(discover.calls.load(Ordering::SeqCst), 1);
        assert_eq!(*dialer.dials.lock(), vec!["10.0.0.1:10080".to_owned()]);
        let reqs = seen_reqs.lock();
        assert_eq!(reqs.len(), 2);
        assert_eq!(
            reqs[0],
            AutoIDRequest {
                db_id: 10,
                tbl_id: 20,
                is_unsigned: true,
                n: 0,
                increment: 1,
                offset: 1,
                keyspace_id: NULLSPACE_ID,
            }
        );
    }

    #[tokio::test]
    async fn single_point_alloc_switches_leader_on_rpc_error_and_cas_dedups_reset() {
        let discover = Arc::new(MockDiscover::new(Some("10.0.0.1:10080")));
        let discover_for_cb = Arc::clone(&discover);
        let dialer = Arc::new(MockDialer {
            dials: Mutex::new(Vec::new()),
            behavior: Arc::new(move |addr, _req| {
                if addr == "10.0.0.1:10080" {
                    // Simulate leader transfer in etcd right as old leader rejects with "not leader".
                    discover_for_cb.set_addr(Some("10.0.0.2:10080"));
                    Err(AutoIDRpcError::Rpc(errors::new(
                        "rpc error: code = Unknown desc = not leader",
                    )))
                } else {
                    Ok(AutoIDResponse {
                        min: 99,
                        max: 99,
                        errmsg: Vec::new(),
                    })
                }
            }),
        });
        let cd = Arc::new(
            new_client_discover(
                Arc::clone(&discover) as Arc<dyn AutoIDLeaderDiscover>,
                Arc::clone(&dialer) as Arc<dyn AutoIDRpcDialer>,
            )
            .with_request_timeout(Duration::from_secs(3)),
        );
        let alloc = SinglePointAlloc::new(1, 7, false, NULLSPACE_ID, Some(Arc::clone(&cd)));

        assert_eq!(alloc.next_global_auto_id().await.unwrap(), 100);
        assert_eq!(
            *dialer.dials.lock(),
            vec!["10.0.0.1:10080".to_owned(), "10.0.0.2:10080".to_owned()]
        );
        assert_eq!(cd.version(), 1);

        // Stale version reset is a no-op (CAS fails when version != 0); connection stays intact.
        cd.reset_conn_versioned(0, None).await;
        assert_eq!(cd.version(), 1);
        assert_eq!(alloc.next_global_auto_id().await.unwrap(), 100);
        assert_eq!(dialer.dials.lock().len(), 2);
    }

    #[tokio::test]
    async fn single_point_alloc_times_out_cleanly_when_no_leader_in_etcd() {
        let discover = Arc::new(MockDiscover::new(None));
        let dialer = Arc::new(MockDialer {
            dials: Mutex::new(Vec::new()),
            behavior: Arc::new(|_, _| unreachable!("dialer should not be invoked")),
        });
        let cd = Arc::new(
            new_client_discover(
                Arc::clone(&discover) as Arc<dyn AutoIDLeaderDiscover>,
                Arc::clone(&dialer) as Arc<dyn AutoIDRpcDialer>,
            )
            .with_request_timeout(Duration::from_millis(550)),
        );
        let alloc = SinglePointAlloc::new(1, 7, false, NULLSPACE_ID, Some(cd));

        let started = Instant::now();
        let err = alloc.next_global_auto_id().await.unwrap_err();
        let elapsed = started.elapsed();

        assert!(
            err.to_string().contains("context deadline exceeded")
                && err.to_string().contains("autoid service leader not found"),
            "unexpected error: {err}"
        );
        // Should back off (400ms first step) and terminate around the 550ms deadline without hanging.
        assert!(
            elapsed >= Duration::from_millis(400),
            "elapsed: {elapsed:?}"
        );
        assert!(elapsed < Duration::from_secs(2), "elapsed: {elapsed:?}");
        assert!(discover.calls.load(Ordering::SeqCst) >= 2);
        assert!(dialer.dials.lock().is_empty());
    }

    #[tokio::test]
    async fn single_point_alloc_cancels_without_resetting_connection() {
        let discover = Arc::new(MockDiscover::new(Some("10.0.0.1:10080")));
        let dialer = Arc::new(MockDialer {
            dials: Mutex::new(Vec::new()),
            behavior: Arc::new(|_, _| {
                Err(AutoIDRpcError::Cancelled(errors::new("context canceled")))
            }),
        });
        let cd = Arc::new(new_client_discover(
            Arc::clone(&discover) as Arc<dyn AutoIDLeaderDiscover>,
            Arc::clone(&dialer) as Arc<dyn AutoIDRpcDialer>,
        ));
        let alloc = SinglePointAlloc::new(1, 7, false, NULLSPACE_ID, Some(Arc::clone(&cd)));

        let err = alloc.alloc(0, 1, 1, None, None).await.unwrap_err();
        assert!(err.to_string().contains("context canceled"));
        // Cancelled RPC must NOT reset connection (matches Go autoid_service.go:166-168).
        assert_eq!(cd.version(), 0);
    }

    #[tokio::test]
    async fn single_point_alloc_resets_conn_on_blackholed_leader_timeout_and_rediscovers() {
        let discover = Arc::new(MockDiscover::new(Some("10.0.0.1:10080")));
        let dialer = Arc::new(MockDialer {
            dials: Mutex::new(Vec::new()),
            behavior: Arc::new(|addr, _req| {
                if addr == "10.0.0.1:10080" {
                    Err(AutoIDRpcError::DeadlineExceeded(errors::new(
                        "context deadline exceeded",
                    )))
                } else {
                    Ok(AutoIDResponse {
                        min: 200,
                        max: 200,
                        errmsg: Vec::new(),
                    })
                }
            }),
        });
        let cd = Arc::new(
            new_client_discover(
                Arc::clone(&discover) as Arc<dyn AutoIDLeaderDiscover>,
                Arc::clone(&dialer) as Arc<dyn AutoIDRpcDialer>,
            )
            .with_request_timeout(Duration::from_millis(300)),
        );
        let alloc = SinglePointAlloc::new(1, 7, false, NULLSPACE_ID, Some(Arc::clone(&cd)));

        // First call hits a partitioned/blackholed leader that exhausts the entire budget:
        // returns context deadline exceeded AND resets the cached connection (version 0 -> 1).
        let err = alloc.next_global_auto_id().await.unwrap_err();
        assert!(
            err.to_string().contains("context deadline exceeded"),
            "unexpected error: {err}"
        );
        assert_eq!(cd.version(), 1);
        assert_eq!(*dialer.dials.lock(), vec!["10.0.0.1:10080".to_owned()]);

        // Etcd now points to the newly elected leader; the next call must re-query etcd and dial it.
        discover.set_addr(Some("10.0.0.2:10080"));
        assert_eq!(alloc.next_global_auto_id().await.unwrap(), 201);
        assert_eq!(discover.calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            *dialer.dials.lock(),
            vec!["10.0.0.1:10080".to_owned(), "10.0.0.2:10080".to_owned()]
        );
    }
}
