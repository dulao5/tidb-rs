//! go-file: pkg/table/tables/state_remote.go
//!
//! Remote lease state machine for cached tables (`mysql.table_cache_meta`), block D06.4 part 2
//! (`specs/D06.4-table/cached-table-spec.md` §2).
//!
//! Only the read-side lease protocol (`Load`, `LockForRead`, `RenewReadLease`) is ported; write-side
//! locking (`LockForWrite`, `lockForWriteOnce`, `waitForLeaseExpire`, `RenewWriteLease`) is
//! permanently exempted as write-path-only (`X`, Rule 11: read-only nodes never execute DML).

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use tidb_base::Error;

// go-exception: X stateRemoteHandle.LockForWrite (write path only, D06.4 cached-table-spec.md §1.2, Rule 11)
// go-exception: X stateRemoteHandle.lockForWriteOnce (write path only, D06.4 cached-table-spec.md §1.2, Rule 11)
// go-exception: X waitForLeaseExpire (write path only, D06.4 cached-table-spec.md §1.2, Rule 11)
// go-exception: X stateRemoteHandle.RenewWriteLease (write path only, D06.4 cached-table-spec.md §1.2, Rule 11)

/// `CachedTableLockType` defines the lock state stored in `mysql.table_cache_meta.lock_type`.
///
/// The numeric discriminants match Go's `iota` (0..=3); MySQL ENUM wire values are 1-based
/// (`1 = NONE`, `2 = READ`, `3 = INTEND`, `4 = WRITE`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum CachedTableLockType {
    /// No lock (`NONE`, MySQL ENUM 1).
    #[default]
    None = 0,
    /// Read lease (`READ`, MySQL ENUM 2).
    Read = 1,
    /// Write intention while waiting for existing read lease to expire (`INTEND`, MySQL ENUM 3).
    Intend = 2,
    /// Active write lock (`WRITE`, MySQL ENUM 4).
    Write = 3,
}

impl CachedTableLockType {
    /// Returns the Go `CachedTableLockType.String()` canonical name.
    // go: CachedTableLockType.String L1
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::Read => "READ",
            Self::Intend => "INTEND",
            Self::Write => "WRITE",
        }
    }

    /// Converts a 1-based MySQL ENUM integer (`1..=4`) from `mysql.table_cache_meta.lock_type`
    /// into [`CachedTableLockType`] (Go `state_remote.go:444`: `CachedTableLockType(col1.Value - 1)`).
    // glue: MySQL 1-based ENUM value conversion
    pub fn from_mysql_enum_value(val: u64) -> Result<Self, Error> {
        match val {
            1 => Ok(Self::None),
            2 => Ok(Self::Read),
            3 => Ok(Self::Intend),
            4 => Ok(Self::Write),
            other => Err(tidb_base::errors::new(format!(
                "invalid mysql.table_cache_meta lock_type enum value {other}"
            ))),
        }
    }

    /// Converts [`CachedTableLockType`] into the 1-based MySQL ENUM value (`1..=4`).
    // glue: MySQL 1-based ENUM value conversion
    pub fn to_mysql_enum_value(self) -> u64 {
        u64::from(self as u8) + 1
    }
}

impl fmt::Display for CachedTableLockType {
    // glue: Display delegating to CachedTableLockType::as_str
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Decoded row from `mysql.table_cache_meta` (`tid` is the handle key).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TableCacheMetaRow {
    pub lock_type: CachedTableLockType,
    pub lease: u64,
    pub old_read_lease: u64,
}

/// Optimistic KV transaction over `mysql.table_cache_meta` (dependency-inverted from
/// `tidb-store`, `specs/D06.4-table/cached-table-spec.md` §2.3).
///
/// Implementations MUST disable automatic commit retries (matching Go
/// `set @@session.tidb_retry_limit = 0` in `state_remote.go:403`).
#[async_trait]
pub trait TableCacheMetaTxn: Send {
    /// Start timestamp (`txnTS`) obtained from PD TSO when the transaction began.
    // glue: interface method TableCacheMetaTxn.start_ts
    fn start_ts(&self) -> u64;

    /// Point-reads the `mysql.table_cache_meta` row for `tid`.
    /// Must return an error containing `"table_cache_meta tid not exist {tid}"` if absent.
    async fn load_meta_row(&mut self, tid: i64) -> Result<TableCacheMetaRow, Error>;

    /// Updates `lock_type` and `lease` for `tid`, preserving `old_read_lease`.
    async fn update_meta_row(
        &mut self,
        tid: i64,
        lock_type: CachedTableLockType,
        lease: u64,
        old_read_lease: u64,
    ) -> Result<(), Error>;

    /// Commits the optimistic transaction (no automatic retry on write conflict).
    async fn commit(self: Box<Self>) -> Result<(), Error>;

    /// Rolls back the optimistic transaction.
    async fn rollback(self: Box<Self>) -> Result<(), Error>;
}

/// Control-plane store backing `mysql.table_cache_meta` reads and optimistic read-lease writes
/// (`specs/D06.4-table/cached-table-spec.md` §2.3).
#[async_trait]
pub trait TableCacheMetaStore: Send + Sync {
    /// Starts a new optimistic transaction with retry disabled.
    async fn begin_optimistic(&self) -> Result<Box<dyn TableCacheMetaTxn>, Error>;

    /// Reads the `mysql.table_cache_meta` row for `tid` at a fresh read-only snapshot.
    async fn load_meta_row(&self, tid: i64) -> Result<TableCacheMetaRow, Error>;
}

/// Go `StateRemote` interface (read-side methods only; write-side methods are `X`, Rule 11).
///
/// Not thread-safe: callers serialize access through `TokenLimit` (`tokio::sync::Mutex`).
#[async_trait]
pub trait StateRemote: Send {
    /// `Load`: obtains the current `(lock_type, lease)` for `tid`.
    async fn load(&mut self, tid: i64) -> Result<(CachedTableLockType, u64), Error>;

    /// `LockForRead`: attempts to acquire or extend a `READ` lease up to `new_lease`.
    /// Returns `Ok(true)` if the protocol guarantees TiKV data for `tid` will not be modified
    /// until `new_lease` expires.
    async fn lock_for_read(&mut self, tid: i64, new_lease: u64) -> Result<bool, Error>;

    /// `RenewReadLease`: attempts to extend the `READ` lease from `old_local_lease` to
    /// `new_value`. Returns the valid remote lease (> 0) on success, or `0` on failure / ABA.
    async fn renew_read_lease(
        &mut self,
        tid: i64,
        old_local_lease: u64,
        new_value: u64,
    ) -> Result<u64, Error>;
}

/// Rust port of Go `stateRemoteHandle` (`state_remote.go:84`).
///
/// Maintains a possibly stale local copy of `(lock_type, lease, old_read_lease)` to short-circuit
/// `lock_for_read` when a remote write/intend lock is known to cover `new_lease`.
pub struct StateRemoteHandle {
    store: Arc<dyn TableCacheMetaStore>,
    lock_type: CachedTableLockType,
    lease: u64,
    old_read_lease: u64,
}

/// Creates a new [`StateRemoteHandle`] over `store` (Go `NewStateRemote`).
// go: NewStateRemote L2 (takes TableCacheMetaStore instead of internal SQL executor)
pub fn new_state_remote(store: Arc<dyn TableCacheMetaStore>) -> StateRemoteHandle {
    StateRemoteHandle {
        store,
        lock_type: CachedTableLockType::None,
        lease: 0,
        old_read_lease: 0,
    }
}

impl StateRemoteHandle {
    /// Returns the locally cached `(lock_type, lease, old_read_lease)` (tests / diagnostics).
    // glue: read local cached state for unit tests
    pub fn local_state(&self) -> (CachedTableLockType, u64, u64) {
        (self.lock_type, self.lease, self.old_read_lease)
    }

    // go: stateRemoteHandle.beginTxn L2 (direct KV optimistic txn via TableCacheMetaStore)
    async fn begin_txn(&self) -> Result<Box<dyn TableCacheMetaTxn>, Error> {
        self.store.begin_optimistic().await
    }

    // go: stateRemoteHandle.commitTxn L2 (direct KV optimistic txn commit)
    async fn commit_txn(txn: Box<dyn TableCacheMetaTxn>) -> Result<(), Error> {
        txn.commit().await
    }

    // go: stateRemoteHandle.rollbackTxn L2 (direct KV optimistic txn rollback)
    async fn rollback_txn(txn: Box<dyn TableCacheMetaTxn>) -> Result<(), Error> {
        txn.rollback().await
    }

    // go: stateRemoteHandle.loadRow L2 (direct KV point get + rowcodec decode instead of SQL)
    // go: stateRemoteHandle.execSQL L2 (direct KV meta store replaces internal SQL execution)
    async fn load_row(
        &mut self,
        txn: &mut dyn TableCacheMetaTxn,
        tid: i64,
    ) -> Result<TableCacheMetaRow, Error> {
        let row = txn.load_meta_row(tid).await?;
        self.lock_type = row.lock_type;
        self.lease = row.lease;
        self.old_read_lease = row.old_read_lease;
        Ok(row)
    }

    // go: stateRemoteHandle.updateRow L2 (direct KV rowcodec v2 put preserving oldReadLease)
    async fn update_row(
        txn: &mut dyn TableCacheMetaTxn,
        tid: i64,
        lock_type: CachedTableLockType,
        lease: u64,
        old_read_lease: u64,
    ) -> Result<(), Error> {
        txn.update_meta_row(tid, lock_type, lease, old_read_lease)
            .await
    }

    // go: stateRemoteHandle.runInTxn L2 (optimistic KV txn with retry disabled and rollback on err)
    async fn run_in_txn<T, F>(&mut self, f: F) -> Result<T, Error>
    where
        F: for<'a> FnOnce(
            &'a mut Self,
            &'a mut dyn TableCacheMetaTxn,
            u64,
        ) -> futures::future::BoxFuture<'a, Result<T, Error>>,
    {
        let mut txn = self.begin_txn().await?;
        let txn_ts = txn.start_ts();
        match f(self, txn.as_mut(), txn_ts).await {
            Ok(out) => {
                Self::commit_txn(txn).await?;
                Ok(out)
            }
            Err(err) => {
                if let Err(rb_err) = Self::rollback_txn(txn).await {
                    tidb_base::log_warn!(
                        "rollback table_cache_meta txn failed",
                        "error" => &rb_err,
                    );
                }
                Err(err)
            }
        }
    }
}

#[async_trait]
impl StateRemote for StateRemoteHandle {
    // go: stateRemoteHandle.Load L1
    async fn load(&mut self, tid: i64) -> Result<(CachedTableLockType, u64), Error> {
        let row = self.store.load_meta_row(tid).await?;
        self.lock_type = row.lock_type;
        self.lease = row.lease;
        self.old_read_lease = row.old_read_lease;
        Ok((row.lock_type, row.lease))
    }

    // go: stateRemoteHandle.LockForRead L1
    async fn lock_for_read(&mut self, tid: i64, new_lease: u64) -> Result<bool, Error> {
        if self.lease >= new_lease {
            // There is a write lock or intention, don't lock for read.
            if matches!(
                self.lock_type,
                CachedTableLockType::Intend | CachedTableLockType::Write
            ) {
                return Ok(false);
            }
        }

        self.run_in_txn(move |handle, txn, now| {
            Box::pin(async move {
                let row = handle.load_row(txn, tid).await?;
                // The old lock is outdated, clear orphan lock.
                if now > row.lease {
                    if new_lease > now {
                        // Note the check, don't decrease the lease value!
                        Self::update_row(
                            txn,
                            tid,
                            CachedTableLockType::Read,
                            new_lease,
                            row.old_read_lease,
                        )
                        .await?;
                        return Ok(true);
                    }
                    return Ok(false);
                }

                match row.lock_type {
                    CachedTableLockType::None | CachedTableLockType::Read => {
                        if new_lease > row.lease {
                            // Note the check, don't decrease lease value!
                            Self::update_row(
                                txn,
                                tid,
                                CachedTableLockType::Read,
                                new_lease,
                                row.old_read_lease,
                            )
                            .await?;
                        }
                        Ok(true)
                    }
                    CachedTableLockType::Write | CachedTableLockType::Intend => Ok(false),
                }
            })
        })
        .await
    }

    // go: stateRemoteHandle.RenewReadLease L1
    async fn renew_read_lease(
        &mut self,
        tid: i64,
        old_local_lease: u64,
        new_value: u64,
    ) -> Result<u64, Error> {
        self.run_in_txn(move |handle, txn, now| {
            Box::pin(async move {
                let row = handle.load_row(txn, tid).await?;

                if now >= row.lease {
                    // Read lock had already expired, fail to renew.
                    return Ok(0);
                }
                if row.lock_type != CachedTableLockType::Read {
                    // Not read lock, fail to renew.
                    return Ok(0);
                }

                // It means that the lease had already been changed by some other TiDB instances.
                if old_local_lease != row.lease {
                    // 1. Data in [cacheDataTS -------- oldLocalLease) time range is immutable.
                    // 2. Data in [              now ------------------- remoteLease) time range is immutable.
                    //
                    // If now < oldLocalLease, data in the entire combined range is immutable,
                    // so the old cache data is still available.
                    if now < old_local_lease {
                        return Ok(row.lease);
                    }
                    // Otherwise, there might have been a write operation between oldLocalLease and
                    // the new remoteLease; fail the renew.
                    return Ok(0);
                }

                if new_value > row.lease {
                    // Lease should never decrease!
                    Self::update_row(
                        txn,
                        tid,
                        CachedTableLockType::Read,
                        new_value,
                        row.old_read_lease,
                    )
                    .await?;
                    Ok(new_value)
                } else {
                    Ok(row.lease)
                }
            })
        })
        .await
    }
}
