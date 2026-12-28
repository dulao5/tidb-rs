//! go-file: pkg/store/driver/error/error.go
//!
//! The TiKV error instances and `ToTiDBErr`, which turns a client-go error into a TiDB
//! error.
//!
//! client-go is replaced by the client-rust fork (L3, ADR 0008), so the errors `ToTiDBErr`
//! receives are client-rust's [`tikv_client::Error`]s. [`client_go_error`] says which
//! client-go error a client-rust error stands for (the identity Go's `errors.Is` /
//! `errors.As` tests); `to_tidb_err` then keeps Go's order of checks. client-go errors
//! client-rust never returns (latches, the write path, TiFlash, the SQL killer's
//! interrupt signals, PD resource groups) are listed in that order as comments.

// Go identifiers for the error instances (M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::LazyLock;

use tidb_base::Error;
use tidb_base::dbterror::{ClassTiKV, exeerrors};
use tidb_base::errno;
use tidb_base::go_args;
use tidb_base::gofmt::Arg;
use tidb_base::terror;
use tidb_memory::sqlkiller::{
    KillSignal, MaxExecTimeExceeded, QueryInterrupted, QueryMemoryExceeded, RunawayQueryExceeded,
    ServerMemoryExceeded,
};
use tikv_client::metrics::BackoffType;
use tikv_client::proto::{errorpb, kvrpcpb};

/// ErrTokenLimit is the error that token is up to the limit.
pub static ErrTokenLimit: LazyLock<Error> =
    LazyLock::new(|| ClassTiKV.new_std(errno::ErrTiKVStoreLimit));
/// ErrTiKVServerTimeout is the error when tikv server is timeout.
pub static ErrTiKVServerTimeout: LazyLock<Error> =
    LazyLock::new(|| ClassTiKV.new_std(errno::ErrTiKVServerTimeout));
pub static ErrTiFlashServerTimeout: LazyLock<Error> =
    LazyLock::new(|| ClassTiKV.new_std(errno::ErrTiFlashServerTimeout));
/// ErrGCTooEarly is the error that GC life time is shorter than transaction duration
pub static ErrGCTooEarly: LazyLock<Error> =
    LazyLock::new(|| ClassTiKV.new_std(errno::ErrGCTooEarly));
/// ErrTiKVStaleCommand is the error that the command is stale in tikv.
pub static ErrTiKVStaleCommand: LazyLock<Error> =
    LazyLock::new(|| ClassTiKV.new_std(errno::ErrTiKVStaleCommand));
/// ErrQueryInterrupted is the error when the query is interrupted.
pub static ErrQueryInterrupted: LazyLock<Error> =
    LazyLock::new(|| ClassTiKV.new_std(errno::ErrQueryInterrupted));
/// ErrTiKVMaxTimestampNotSynced is the error that tikv's max timestamp is not synced.
pub static ErrTiKVMaxTimestampNotSynced: LazyLock<Error> =
    LazyLock::new(|| ClassTiKV.new_std(errno::ErrTiKVMaxTimestampNotSynced));
/// ErrLockAcquireFailAndNoWaitSet is the error that acquire the lock failed while no wait is
/// set.
pub static ErrLockAcquireFailAndNoWaitSet: LazyLock<Error> =
    LazyLock::new(|| ClassTiKV.new_std(errno::ErrLockAcquireFailAndNoWaitSet));
pub static ErrResolveLockTimeout: LazyLock<Error> =
    LazyLock::new(|| ClassTiKV.new_std(errno::ErrResolveLockTimeout));
/// ErrLockWaitTimeout is the error that wait for the lock is timeout.
pub static ErrLockWaitTimeout: LazyLock<Error> =
    LazyLock::new(|| ClassTiKV.new_std(errno::ErrLockWaitTimeout));
/// ErrTiKVServerBusy is the error when tikv server is busy.
pub static ErrTiKVServerBusy: LazyLock<Error> =
    LazyLock::new(|| ClassTiKV.new_std(errno::ErrTiKVServerBusy));
/// ErrTiFlashServerBusy is the error that tiflash server is busy.
pub static ErrTiFlashServerBusy: LazyLock<Error> =
    LazyLock::new(|| ClassTiKV.new_std(errno::ErrTiFlashServerBusy));
/// ErrPDServerTimeout is the error when pd server is timeout.
pub static ErrPDServerTimeout: LazyLock<Error> =
    LazyLock::new(|| ClassTiKV.new_std(errno::ErrPDServerTimeout));
/// ErrRegionUnavailable is the error when region is not available.
pub static ErrRegionUnavailable: LazyLock<Error> =
    LazyLock::new(|| ClassTiKV.new_std(errno::ErrRegionUnavailable));
/// ErrResourceGroupNotExists is the error when resource group does not exist.
pub static ErrResourceGroupNotExists: LazyLock<Error> =
    LazyLock::new(|| ClassTiKV.new_std(errno::ErrResourceGroupNotExists));
/// ErrResourceGroupConfigUnavailable is the error when resource group configuration is
/// unavailable.
pub static ErrResourceGroupConfigUnavailable: LazyLock<Error> =
    LazyLock::new(|| ClassTiKV.new_std(errno::ErrResourceGroupConfigUnavailable));
/// ErrResourceGroupThrottled is the error when resource group is exceeded quota limitation
pub static ErrResourceGroupThrottled: LazyLock<Error> =
    LazyLock::new(|| ClassTiKV.new_std(errno::ErrResourceGroupThrottled));
/// ErrUnknown is the unknow error.
pub static ErrUnknown: LazyLock<Error> = LazyLock::new(|| ClassTiKV.new_std(errno::ErrUnknown));

/// An error of the client-go surface the driver calls (`txnsnapshot.KVSnapshot`,
/// `tikv.KVStore`, `retry.Backoffer`), as the client-rust adapter returns it.
#[derive(Debug)]
pub enum TiKVError {
    /// `tikverr.ErrNotExist`: client-rust returns `Ok(None)` for a missing key, which the
    /// adapter turns into this.
    NotExist,
    /// An error of client-rust.
    Client(Box<tikv_client::Error>),
    /// A plain Go error the client-go code builds itself (`errors.Errorf`), already a TiDB
    /// error; `ToTiDBErr` returns it as is (`errors.Trace`).
    Plain(Error),
}

impl From<tikv_client::Error> for TiKVError {
    // glue: client-rust error into the boundary error
    fn from(e: tikv_client::Error) -> TiKVError {
        TiKVError::Client(Box::new(e))
    }
}

/// The client-go error a [`TiKVError`] stands for: the cases of `ToTiDBErr` and of
/// txn/error.go `extractKeyErr` that client-rust can produce.
#[derive(Debug)]
pub(crate) enum ClientGoError<'a> {
    /// `tikverr.ErrNotExist`.
    NotExist,
    /// `*tikverr.ErrWriteConflict` (from a `KeyError.conflict`).
    WriteConflict(&'a kvrpcpb::WriteConflict),
    /// `*tikverr.ErrRetryable` (from a `KeyError.retryable`).
    Retryable(&'a str),
    /// `tikverr.ErrTiKVServerTimeout` (a `tikvRPC` budget ran out).
    TiKVServerTimeout,
    /// `tikverr.ErrPDServerTimeout` (a `pdRPC` budget ran out).
    PDServerTimeout,
    /// `tikverr.ErrTiKVServerBusy` (a `tikvServerBusy` budget ran out).
    TiKVServerBusy,
    /// `tikverr.ErrTiKVStaleCommand`.
    TiKVStaleCommand,
    /// `tikverr.ErrTiKVMaxTimestampNotSynced` (a `maxTsNotSynced` budget ran out).
    TiKVMaxTimestampNotSynced,
    /// `tikverr.ErrResolveLockTimeout` (a `txnLockFast` / `txnNotFound` budget ran out, or
    /// client-rust gave up resolving a lock).
    ResolveLockTimeout,
    /// `tikverr.ErrRegionUnavailable` (a `regionMiss` / `regionScheduling` budget ran out,
    /// or client-rust returned a region error it did not retry).
    RegionUnavailable,
    /// `*tikverr.ErrTokenLimit` (per-store in-flight request limit `tidb_store_limit` exceeded).
    TokenLimit(u64),
    /// `tikverr.ErrResultUndetermined`.
    Undetermined,
    /// `*pderr.ErrClientGetResourceGroup` (PD resource group lookup failed / missing).
    ResourceGroupNotExists(&'a str),
    /// `pderr.ErrClientResourceGroupConfigUnavailable` (the group has no request units).
    ResourceGroupConfigUnavailable,
    /// `pderr.ErrClientResourceGroupThrottled` (the group's tokens would come too late).
    ResourceGroupThrottled,
    /// Any other error: Go `errors.Trace(err)`, the error with its message.
    Other(Error),
}

/// The client-go error a client-rust error stands for (ADR 0008).
///
/// - A spent time budget ([`tikv_client::Error::BackoffExhausted`]) is client-go's
///   `longestSleepCfg.err` (config/retry/config.go:122-140): the error of the kind it slept on
///   longest.
/// - A per-key error is client-go's `tikverr.ExtractKeyErr` (error/error.go:304).
/// - Region errors client-rust returns without retrying them under the budget, and
///   `LeaderNotFound`, are what client-go reports after retrying them under `BoRegionMiss`:
///   `ErrRegionUnavailable`. A lock client-rust could not resolve is client-go's
///   `ErrResolveLockTimeout`.
/// - Everything else (gRPC and PD errors client-rust did not retry, internal errors) keeps
///   its message: Go's `errors.Trace`.
// go-l3: ADR-0008 client-go error ExtractKeyErr / config/retry Config.err
pub(crate) fn client_go_error(err: &TiKVError) -> ClientGoError<'_> {
    use tikv_client::Error as E;
    let e = match err {
        TiKVError::NotExist => return ClientGoError::NotExist,
        TiKVError::Plain(e) => return ClientGoError::Other(e.clone()),
        TiKVError::Client(e) => &**e,
    };
    match e {
        E::BackoffExhausted { kind, .. } => match kind {
            BackoffType::TikvRpc => ClientGoError::TiKVServerTimeout,
            BackoffType::PdRpc => ClientGoError::PDServerTimeout,
            BackoffType::TikvLockFast | BackoffType::TxnNotFound => {
                ClientGoError::ResolveLockTimeout
            }
            BackoffType::RegionMiss | BackoffType::RegionScheduling => {
                ClientGoError::RegionUnavailable
            }
            BackoffType::RegionNotInitialized => {
                ClientGoError::Other(tidb_base::errors::errorf("region not Initialized", &[]))
            }
            BackoffType::ServerBusy => ClientGoError::TiKVServerBusy,
            BackoffType::StaleCommand => ClientGoError::TiKVStaleCommand,
            BackoffType::MaxTimestampNotSynced => ClientGoError::TiKVMaxTimestampNotSynced,
            BackoffType::DiskFull => {
                ClientGoError::Other(tidb_base::errors::errorf("tikv disk full", &[]))
            }
            BackoffType::RegionRecoveryInProgress => ClientGoError::Other(
                tidb_base::errors::errorf("region is being online unsafe recovered", &[]),
            ),
            BackoffType::IsWitness => {
                ClientGoError::Other(tidb_base::errors::errorf("peer is witness", &[]))
            }
        },
        E::UndeterminedError(_) => ClientGoError::Undetermined,
        E::KeyError(k) => extract_key_err(k),
        // client-go stops at the first key error of a batch.
        E::MultipleKeyErrors(v) => match v.first() {
            Some(E::KeyError(k)) => extract_key_err(k),
            _ => ClientGoError::Other(Error::plain(e.to_string())),
        },
        E::ResolveLockError(_) => ClientGoError::ResolveLockTimeout,
        E::RegionError(region_err) => extract_region_err(region_err),
        E::MultipleRegionErrors(v) => match v.first() {
            Some(E::RegionError(region_err)) => extract_region_err(region_err),
            _ => ClientGoError::RegionUnavailable,
        },
        E::NoCurrentRegions
        | E::EntryNotFoundInRegionCache
        | E::RegionForKeyNotFound { .. }
        | E::RegionForRangeNotFound { .. }
        | E::RegionNotFoundInResponse { .. }
        | E::LeaderNotFound { .. } => ClientGoError::RegionUnavailable,
        E::TxnNotFound(t) => ClientGoError::Other(tidb_base::errors::errorf(
            "txn %d not found",
            &[Arg::from(t.start_ts)],
        )),
        E::ResourceGroupError { name, .. } => ClientGoError::ResourceGroupNotExists(name),
        E::ResourceGroupConfigUnavailable(_) => ClientGoError::ResourceGroupConfigUnavailable,
        E::ResourceGroupThrottled { .. } => ClientGoError::ResourceGroupThrottled,
        E::TokenLimit { store_id } => ClientGoError::TokenLimit(*store_id),
        _ => ClientGoError::Other(Error::plain(e.to_string())),
    }
}

/// client-go `tikverr.ExtractKeyErr` (error/error.go:304): the error of a
/// `kvrpcpb.KeyError`. The assertion-failed case is the write path (not returned by reads).
// go-l3: ADR-0008 client-go error ExtractKeyErr
fn extract_key_err(key_err: &kvrpcpb::KeyError) -> ClientGoError<'_> {
    if let Some(conflict) = &key_err.conflict {
        return ClientGoError::WriteConflict(conflict);
    }
    if !key_err.retryable.is_empty() {
        return ClientGoError::Retryable(&key_err.retryable);
    }
    if !key_err.abort.is_empty() {
        let err =
            tidb_base::errors::errorf("tikv aborts txn: %s", &[Arg::from(key_err.abort.clone())]);
        tidb_base::log_warn!("2PC failed", "error" => &err);
        return ClientGoError::Other(err);
    }
    if let Some(too_large) = &key_err.commit_ts_too_large {
        let err = tidb_base::errors::errorf(
            "commit TS %v is too large",
            &[Arg::from(too_large.commit_ts)],
        );
        tidb_base::log_warn!("2PC failed", "error" => &err);
        return ClientGoError::Other(err);
    }
    if let Some(not_found) = &key_err.txn_not_found {
        return ClientGoError::Other(tidb_base::errors::errorf(
            "txn %d not found",
            &[Arg::from(not_found.start_ts)],
        ));
    }
    ClientGoError::Other(tidb_base::errors::errorf(
        "unexpected KeyError: %s",
        &[Arg::from(format!("{key_err:?}"))],
    ))
}

/// Maps `errorpb::Error` returned without retrying to client-go's error strings / `ErrRegionUnavailable`
/// (`client-go/internal/locate/region_request.go:1870-1897` for flashback, fallback `ErrRegionUnavailable`).
// go-l3: ADR-0008 client-go region_request.go FlashbackInProgress / FlashbackNotPrepared
fn extract_region_err(region_err: &errorpb::Error) -> ClientGoError<'_> {
    if let Some(fb) = &region_err.flashback_in_progress {
        return ClientGoError::Other(tidb_base::errors::errorf(
            "region %d is in flashback progress, FlashbackStartTS is %d",
            &[Arg::from(fb.region_id), Arg::from(fb.flashback_start_ts)],
        ));
    }
    if let Some(np) = &region_err.flashback_not_prepared {
        return ClientGoError::Other(tidb_base::errors::errorf(
            "region %d is not prepared for the flashback",
            &[Arg::from(np.region_id)],
        ));
    }
    ClientGoError::RegionUnavailable
}

/// Translates a `SqlKiller` signal interrupted at the store/coprocessor boundary into Go's
/// `store/driver/error/error.go:126-142` (`ToTiDBErr` for `tikverr.ErrQueryInterruptedWithSignal`).
///
/// When `conn_id` is `Some(id)`, formats `8175`/`8176` with the real `[conn=<id>]`; when `None`,
/// falls back to Go's `-1` placeholder.
// go-part: ToTiDBErr L1 (ErrQueryInterruptedWithSignal arms)
pub fn store_signal_to_error_with_conn(signal: KillSignal, conn_id: Option<u64>) -> Error {
    match signal {
        QueryInterrupted => ErrQueryInterrupted.clone(),
        MaxExecTimeExceeded => exeerrors::ErrMaxExecTimeExceeded.gen_with_stack_by_args(vec![]),
        QueryMemoryExceeded => match conn_id {
            Some(id) => exeerrors::ErrMemoryExceedForQuery.gen_with_stack_by_args(go_args![id]),
            None => exeerrors::ErrMemoryExceedForQuery.gen_with_stack_by_args(go_args![-1i64]),
        },
        ServerMemoryExceeded => match conn_id {
            Some(id) => exeerrors::ErrMemoryExceedForInstance.gen_with_stack_by_args(go_args![id]),
            None => exeerrors::ErrMemoryExceedForInstance.gen_with_stack_by_args(go_args![-1i64]),
        },
        RunawayQueryExceeded => exeerrors::ErrResourceGroupQueryRunawayInterrupted
            .fast_gen_by_args(go_args!["exceed tidb side"]),
        _ => ErrQueryInterrupted.clone(),
    }
}

/// Translates a `SqlKiller` signal woken via [`tidb_runtime::KillCancel`] using its bound
/// session `conn_id` (falling back to `-1` only when unbound).
// glue: store cancellation error preserving live session ConnID
pub fn store_signal_to_error_for_cancel(
    kc: Option<&tidb_runtime::KillCancel>,
    signal: KillSignal,
) -> Error {
    store_signal_to_error_with_conn(signal, kc.and_then(tidb_runtime::KillCancel::conn_id))
}

/// Translates a `SqlKiller` signal with no connection ID context (`[conn=-1]` for `8175`/`8176`).
// go-part: ToTiDBErr L1 (ErrQueryInterruptedWithSignal arms)
pub fn store_signal_to_error(signal: KillSignal) -> Error {
    store_signal_to_error_with_conn(signal, None)
}

/// The error of `pdOracle.GetExternalTimestamp` as the domain hook returns it. Go's PD client
/// turns a PD response-header error into `errors.New("[pd]" + resErr.Message)` and nothing
/// above it (client-go oracle, `Domain.getExternalTimestamp`) wraps it, so the SQL error is
/// `1105` with that text. The fork returns the header message bare as
/// `Error::PdClientError`; the `[pd]` prefix is added here. Other client-rust errors (gRPC
/// transport, PD unreachable) go through [`to_tidb_err`], which keeps their message.
// glue: PD client GetExternalTimestamp header-error text ("[pd]" + message) for the fork's PdClientError
pub fn external_timestamp_err(err: TiKVError) -> Error {
    if let TiKVError::Client(e) = &err
        && let tikv_client::Error::PdClientError(msg) = &**e
    {
        return tidb_base::errors::new(format!("[pd]{msg}"));
    }
    to_tidb_err(err)
}

/// ToTiDBErr checks and converts a tikv error to a tidb error.
///
/// Go's checks in Go's order; the ones whose client-go error client-rust never returns are
/// comments.
// go: ToTiDBErr L3
pub fn to_tidb_err(err: TiKVError) -> Error {
    let e = client_go_error(&err);
    if matches!(e, ClientGoError::NotExist) {
        return tidb_kv::error::ErrNotExist.clone();
    }

    // *tikverr.ErrWriteConflictInLatch, *tikverr.ErrTxnTooLarge, tikverr.ErrCannotSetNilValue,
    // *tikverr.ErrEntryTooLarge, *tikverr.ErrKeyTooLarge, tikverr.ErrInvalidTxn: the write
    // path (client-rust's transactions are not used for writes by TiDB code).

    if matches!(e, ClientGoError::TiKVServerTimeout) {
        return ErrTiKVServerTimeout.clone();
    }

    if matches!(e, ClientGoError::PDServerTimeout) {
        return ErrPDServerTimeout.gen_with_stack_by_args(vec![Arg::from("")]);
    }

    // *tikverr.ErrPDServerTimeout is also returned as TiKVError::Plain by
    // SafePointCache::check_visibility; non-backoff PD errors from client-rust keep their
    // message.
    // tikverr.ErrTiFlashServerTimeout: TiFlash is DEF.MPP.
    // tikverr.ErrQueryInterruptedWithSignal{...}: client-rust has no SQL killer hook (KILL
    // stops a read by dropping its future, N3).

    if matches!(e, ClientGoError::TiKVServerBusy) {
        return ErrTiKVServerBusy.clone();
    }

    // tikverr.ErrTiFlashServerBusy: TiFlash.
    // *tikverr.ErrGCTooEarly is returned as TiKVError::Plain by SafePointCache::check_visibility.

    if matches!(e, ClientGoError::TiKVStaleCommand) {
        return ErrTiKVStaleCommand.clone();
    }

    if matches!(e, ClientGoError::TiKVMaxTimestampNotSynced) {
        return ErrTiKVMaxTimestampNotSynced.clone();
    }

    // tikverr.ErrLockAcquireFailAndNoWaitSet: the write path.

    if matches!(e, ClientGoError::ResolveLockTimeout) {
        return ErrResolveLockTimeout.clone();
    }

    // tikverr.ErrLockWaitTimeout: pessimistic locking (write path).

    if matches!(e, ClientGoError::RegionUnavailable) {
        return ErrRegionUnavailable.clone();
    }

    if let ClientGoError::TokenLimit(store_id) = e {
        return ErrTokenLimit.gen_with_stack_by_args(vec![Arg::from(store_id)]);
    }

    // tikverr.ErrUnknown: not returned by client-rust.

    if matches!(e, ClientGoError::Undetermined) {
        return terror::ErrResultUndetermined.clone();
    }

    if let ClientGoError::ResourceGroupNotExists(name) = e {
        return ErrResourceGroupNotExists.fast_gen_by_args(go_args![name.to_owned()]);
    }

    if matches!(e, ClientGoError::ResourceGroupConfigUnavailable) {
        return ErrResourceGroupConfigUnavailable.clone();
    }

    if matches!(e, ClientGoError::ResourceGroupThrottled) {
        return ErrResourceGroupThrottled.clone();
    }

    match e {
        ClientGoError::Other(err) => err,
        // The write conflict and retryable errors are extractKeyErr's; ToTiDBErr traces them.
        ClientGoError::WriteConflict(_) | ClientGoError::Retryable(_) => match err {
            TiKVError::Client(c) => Error::plain(c.to_string()),
            TiKVError::Plain(p) => p,
            TiKVError::NotExist => unreachable!(),
        },
        _ => unreachable!(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exhausted(kind: BackoffType) -> TiKVError {
        tikv_client::Error::BackoffExhausted {
            kind,
            last: Box::new(tikv_client::Error::StringError("last".to_owned())),
        }
        .into()
    }

    /// client-go's `ErrTiDBShuttingDown`, which `ToTiDBErr` passes on as it is.
    #[test]
    fn shutting_down() {
        let e = to_tidb_err(tikv_client::Error::ShuttingDown.into());
        assert_eq!(e.to_string(), "tidb server shutting down");
    }

    /// client-go's `longestSleepCfg` errors, through `ToTiDBErr`.
    #[test]
    fn spent_budgets() {
        for (kind, code) in [
            (BackoffType::TikvRpc, errno::ErrTiKVServerTimeout),
            (BackoffType::PdRpc, errno::ErrPDServerTimeout),
            (BackoffType::TikvLockFast, errno::ErrResolveLockTimeout),
            (BackoffType::TxnNotFound, errno::ErrResolveLockTimeout),
            (BackoffType::RegionMiss, errno::ErrRegionUnavailable),
            (BackoffType::RegionScheduling, errno::ErrRegionUnavailable),
            (BackoffType::ServerBusy, errno::ErrTiKVServerBusy),
            (BackoffType::StaleCommand, errno::ErrTiKVStaleCommand),
            (
                BackoffType::MaxTimestampNotSynced,
                errno::ErrTiKVMaxTimestampNotSynced,
            ),
        ] {
            let e = to_tidb_err(exhausted(kind));
            assert_eq!(e.code(), code as isize, "{kind:?}");
        }
        assert_eq!(
            to_tidb_err(exhausted(BackoffType::PdRpc)).to_string(),
            "[tikv:9001]PD server timeout: "
        );
        assert_eq!(
            to_tidb_err(exhausted(BackoffType::RegionMiss)).to_string(),
            "[tikv:9005]Region is unavailable"
        );
        assert_eq!(
            to_tidb_err(exhausted(BackoffType::RegionNotInitialized)).to_string(),
            "region not Initialized"
        );
        assert_eq!(
            to_tidb_err(exhausted(BackoffType::DiskFull)).to_string(),
            "tikv disk full"
        );
        assert_eq!(
            to_tidb_err(exhausted(BackoffType::RegionRecoveryInProgress)).to_string(),
            "region is being online unsafe recovered"
        );
        assert_eq!(
            to_tidb_err(exhausted(BackoffType::IsWitness)).to_string(),
            "peer is witness"
        );
    }

    #[test]
    fn flashback_region_errors_match_client_go_messages() {
        let mk_in_progress = || {
            tikv_client::Error::RegionError(Box::new(errorpb::Error {
                flashback_in_progress: Some(errorpb::FlashbackInProgress {
                    region_id: 22,
                    flashback_start_ts: 88,
                }),
                ..Default::default()
            }))
        };
        let err1 = to_tidb_err(mk_in_progress().into());
        assert_eq!(
            err1.to_string(),
            "region 22 is in flashback progress, FlashbackStartTS is 88"
        );
        assert!(!ErrRegionUnavailable.equal(&err1));

        let not_prepared = tikv_client::Error::RegionError(Box::new(errorpb::Error {
            flashback_not_prepared: Some(errorpb::FlashbackNotPrepared { region_id: 47 }),
            ..Default::default()
        }));
        let err2 = to_tidb_err(not_prepared.into());
        assert_eq!(
            err2.to_string(),
            "region 47 is not prepared for the flashback"
        );
        assert!(!ErrRegionUnavailable.equal(&err2));

        let multi = tikv_client::Error::MultipleRegionErrors(vec![mk_in_progress()]);
        let err3 = to_tidb_err(multi.into());
        assert_eq!(
            err3.to_string(),
            "region 22 is in flashback progress, FlashbackStartTS is 88"
        );
    }

    #[test]
    fn not_exist_and_region_errors() {
        assert!(tidb_kv::error::is_err_not_found(&to_tidb_err(
            TiKVError::NotExist
        )));
        let leader = tikv_client::Error::LeaderNotFound {
            region: tikv_client::RegionVerId {
                id: 1,
                conf_ver: 1,
                ver: 1,
            },
        };
        assert!(ErrRegionUnavailable.equal(&to_tidb_err(leader.into())));
        assert!(ErrResolveLockTimeout.equal(&to_tidb_err(
            tikv_client::Error::ResolveLockError(vec![]).into()
        )));
        assert!(
            terror::ErrResultUndetermined.equal(&to_tidb_err(
                tikv_client::Error::UndeterminedError(Box::new(tikv_client::Error::StringError(
                    "x".into()
                )))
                .into()
            ))
        );
    }

    #[test]
    fn key_errors() {
        let abort = kvrpcpb::KeyError {
            abort: "boom".into(),
            ..Default::default()
        };
        let e = to_tidb_err(tikv_client::Error::KeyError(Box::new(abort)).into());
        assert_eq!(e.to_string(), "tikv aborts txn: boom");
        let nf = kvrpcpb::KeyError {
            txn_not_found: Some(kvrpcpb::TxnNotFound {
                start_ts: 7,
                ..Default::default()
            }),
            ..Default::default()
        };
        let e = to_tidb_err(
            tikv_client::Error::MultipleKeyErrors(vec![tikv_client::Error::KeyError(Box::new(nf))])
                .into(),
        );
        assert_eq!(e.to_string(), "txn 7 not found");
        let other = to_tidb_err(tikv_client::Error::StringError("plain".into()).into());
        assert_eq!(other.to_string(), "plain");
    }

    #[test]
    fn store_signal_to_error_matches_go_driver_texts() {
        let e1317 = store_signal_to_error(QueryInterrupted);
        assert!(ErrQueryInterrupted.equal(&e1317));
        assert_eq!(
            e1317.to_string(),
            "[tikv:1317]Query execution was interrupted"
        );

        let e3024 = store_signal_to_error(MaxExecTimeExceeded);
        assert!(exeerrors::ErrMaxExecTimeExceeded.equal(&e3024));
        assert_eq!(
            e3024.to_string(),
            "[executor:3024]Query execution was interrupted, maximum statement execution time exceeded"
        );

        let e8175 = store_signal_to_error(QueryMemoryExceeded);
        assert!(exeerrors::ErrMemoryExceedForQuery.equal(&e8175));
        assert_eq!(
            e8175.to_string(),
            "[executor:8175]Your query has been cancelled due to exceeding the allowed memory limit for a single SQL query. Please try narrowing your query scope or increase the tidb_mem_quota_query limit and try again.[conn=-1]"
        );

        let e8176 = store_signal_to_error(ServerMemoryExceeded);
        assert!(exeerrors::ErrMemoryExceedForInstance.equal(&e8176));
        assert_eq!(
            e8176.to_string(),
            "[executor:8176]Your query has been cancelled due to exceeding the allowed memory limit for the tidb-server instance and this query is currently using the most memory. Please try narrowing your query scope or increase the tidb_server_memory_limit and try again.[conn=-1]"
        );

        let e8253 = store_signal_to_error(RunawayQueryExceeded);
        assert!(exeerrors::ErrResourceGroupQueryRunawayInterrupted.equal(&e8253));
        assert_eq!(
            e8253.to_string(),
            "[executor:8253]Query execution was interrupted, identified as runaway query [exceed tidb side]"
        );

        // Bound KillCancel carries the live session ConnID into 8175 / 8176 errors.
        let killer = tidb_memory::sqlkiller::SqlKiller::new();
        killer
            .conn_id
            .store(10_485_852, std::sync::atomic::Ordering::SeqCst);
        let kc =
            tidb_runtime::KillCancel::with_conn_id(killer.signal_handle(), killer.conn_id_handle());
        let bound_8175 = store_signal_to_error_for_cancel(Some(&kc), QueryMemoryExceeded);
        assert!(
            bound_8175.to_string().ends_with("[conn=10485852]"),
            "expected real conn id, got: {bound_8175}"
        );
        let bound_8176 = store_signal_to_error_for_cancel(Some(&kc), ServerMemoryExceeded);
        assert!(
            bound_8176.to_string().ends_with("[conn=10485852]"),
            "expected real conn id, got: {bound_8176}"
        );
    }

    #[test]
    fn pd_rpc_backoff_exhausted_maps_to_9001_clean_message() {
        let err = to_tidb_err(
            tikv_client::Error::BackoffExhausted {
                kind: BackoffType::PdRpc,
                last: Box::new(tikv_client::Error::PdClientError(
                    "failed to connect to PD endpoints [http://127.0.0.1:2379]".to_owned(),
                )),
            }
            .into(),
        );
        assert!(ErrPDServerTimeout.equal(&err));
        let rendered = err.to_string();
        assert_eq!(rendered, "[tikv:9001]PD server timeout: ");
        assert!(!rendered.contains(".rs:") && !rendered.contains("Member {"));
    }
    #[test]
    fn external_timestamp_pd_header_error_gets_pd_prefix() {
        let err = external_timestamp_err(
            tikv_client::Error::PdClientError("external timestamp unavailable".to_owned()).into(),
        );
        // A plain Go error, not a *terror.Error: the server writes it as 1105 with
        // `err.Error()` as the message.
        assert!(!err.is_normalized());
        assert_eq!(err.error(), b"[pd]external timestamp unavailable".to_vec());
    }

    #[test]
    fn external_timestamp_other_errors_go_through_to_tidb_err() {
        let err = external_timestamp_err(
            tikv_client::Error::BackoffExhausted {
                kind: BackoffType::PdRpc,
                last: Box::new(tikv_client::Error::PdClientError("unreachable".to_owned())),
            }
            .into(),
        );
        assert!(ErrPDServerTimeout.equal(&err));
    }

    #[test]
    fn resource_group_error_maps_to_8249_unknown_resource_group() {
        let err = to_tidb_err(
            tikv_client::Error::ResourceGroupError {
                name: "RG2".to_owned(),
                message: "resource group RG2 does not exist".to_owned(),
            }
            .into(),
        );
        assert!(ErrResourceGroupNotExists.equal(&err));
        assert_eq!(err.to_string(), "[tikv:8249]Unknown resource group 'RG2'");
    }

    #[test]
    fn resource_group_limit_errors_map_to_8251_and_8252() {
        let config = tikv_client::Error::ResourceGroupConfigUnavailable("not configured".into());
        let err = to_tidb_err(config.into());
        assert_eq!(err.code(), 8251);
        assert_eq!(
            err.to_string(),
            "[tikv:8251]Resource group configuration is unavailable"
        );
        let throttled = tikv_client::Error::ResourceGroupThrottled {
            wait: std::time::Duration::from_secs(31),
            rate: 10.0,
            tokens: -310.0,
        };
        let err = to_tidb_err(throttled.into());
        assert_eq!(err.code(), 8252);
        assert_eq!(
            err.to_string(),
            "[tikv:8252]Exceeded resource group quota limitation"
        );
    }

    #[test]
    fn token_limit_error_maps_to_9008_tikv_store_limit() {
        let err = to_tidb_err(tikv_client::Error::TokenLimit { store_id: 42 }.into());
        assert!(ErrTokenLimit.equal(&err));
        assert_eq!(err.code(), errno::ErrTiKVStoreLimit as isize);
        assert_eq!(
            err.to_string(),
            "[tikv:9008]Store token is up to the limit, store id = 42"
        );
    }
}
