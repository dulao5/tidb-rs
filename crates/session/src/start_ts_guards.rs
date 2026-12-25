//! The start timestamps a connection's reads are using, reported to the cluster so that garbage
//! collection keeps the versions they read (`/tidb/server/minstartts`, Go's
//! `InfoSyncer.ReportMinStartTS`).
//!
//! Go reads them from the process list. Here the session's oracle registers each timestamp when
//! it is handed out and the registration ends with the statement, or with the transaction that
//! reads at it.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;
use tidb_base::Error;
use tidb_domain::{MinStartTsTracker, StartTsGuard};
use tidb_sessionctx::variable::session::SessionVars;
use tidb_sessiontxn::sctx::{Oracle, TsFuture};

/// The registered start timestamps of one connection.
#[derive(Clone, Default)]
pub struct StartTsGuards(Arc<Inner>);

#[derive(Default)]
struct Inner {
    /// Tracker of the process; without one nothing is registered.
    tracker: OnceLock<Arc<MinStartTsTracker>>,
    /// Guards registered during the active statement and/or open transaction.
    guards: Mutex<Vec<(u64, StartTsGuard)>>,
    /// Active transaction `start_ts` whose guard must persist across statements until
    /// `COMMIT`/`ROLLBACK`/disconnect (`0` when not in a transaction).
    retained_txn_ts: AtomicU64,
    /// Set whenever a guard is pushed, so that a statement which registered nothing (it reads at
    /// the open transaction's timestamp) does not take the lock.
    dirty: AtomicBool,
}

impl StartTsGuards {
    /// Registers the connection's start timestamps in `tracker` from now on.
    // glue: attaches the process's MinStartTsTracker
    pub fn set_tracker(&self, tracker: Arc<MinStartTsTracker>) {
        let _ = self.0.tracker.set(tracker);
    }

    /// Registers `ts` until the end of the statement or of the transaction reading at it.
    // glue: registers one start timestamp in MinStartTsTracker
    fn register(&self, ts: u64) {
        if let Some(guard) = self.0.tracker.get().and_then(|t| t.register(ts)) {
            self.0.guards.lock().push((ts, guard));
            self.0.dirty.store(true, Ordering::Release);
        }
    }

    /// Prunes the statement's guards while retaining at most one for the active transaction's
    /// `start_ts` (`keep_ts != 0`). With `keep_ts == 0` (no active transaction) all are dropped.
    // glue: ends the registrations of a statement
    fn prune(&self, keep_ts: u64) {
        let mut list = self.0.guards.lock();
        if keep_ts == 0 {
            list.clear();
            return;
        }
        let mut kept = false;
        list.retain(|(ts, _)| {
            let keep = *ts == keep_ts && !kept;
            kept |= keep;
            keep
        });
    }

    /// Takes over the session's transaction state after a statement: keeps the guard of the
    /// active transaction and prunes the others. A stale read transaction, which activates
    /// without asking the oracle, is registered here.
    // glue: keeps the registration of the open transaction
    pub fn sync(&self, vars: &SessionVars) {
        let keep = if vars.in_txn() {
            vars.state.txn_ctx.start_ts
        } else {
            0
        };
        if keep != 0 && !self.0.guards.lock().iter().any(|(ts, _)| *ts == keep) {
            self.register(keep);
        }
        let prev = self.0.retained_txn_ts.swap(keep, Ordering::AcqRel);
        let dirty = self.0.dirty.swap(false, Ordering::AcqRel);
        if prev != keep || dirty {
            self.prune(keep);
        }
    }

    /// Ends every registration (the connection closed).
    // glue: ends the registrations of a connection
    pub fn clear(&self) {
        self.0.retained_txn_ts.store(0, Ordering::Release);
        self.prune(0);
    }

    /// A guard that prunes the statement's registrations when it is dropped, also when the
    /// statement's future or its result set is dropped unfinished.
    // glue: drop guard of a statement's registrations
    pub fn clear_on_drop(&self) -> ClearGuards {
        ClearGuards(self.clone())
    }
}

/// See [`StartTsGuards::clear_on_drop`].
pub struct ClearGuards(StartTsGuards);

impl Drop for ClearGuards {
    // glue: ends the registrations of a statement
    fn drop(&mut self) {
        let inner = &self.0.0;
        if inner.dirty.swap(false, Ordering::AcqRel) {
            self.0.prune(inner.retained_txn_ts.load(Ordering::Acquire));
        }
    }
}

/// An oracle whose start timestamps are registered in a connection's [`StartTsGuards`].
pub struct TrackedOracle {
    inner: Arc<dyn Oracle>,
    guards: StartTsGuards,
}

impl TrackedOracle {
    /// `inner`, registering in `guards`.
    // glue: oracle wrapper registering start timestamps
    pub fn new(inner: Arc<dyn Oracle>, guards: StartTsGuards) -> TrackedOracle {
        TrackedOracle { inner, guards }
    }

    // glue: registers the timestamp once PD answered
    fn track_ts_future(&self, fut: TsFuture) -> TsFuture {
        let guards = self.guards.clone();
        Box::pin(async move {
            let ts = fut.await?;
            guards.register(ts);
            Ok(ts)
        })
    }
}

impl Oracle for TrackedOracle {
    fn get_timestamp_async(&self, txn_scope: &str) -> TsFuture {
        self.track_ts_future(self.inner.get_timestamp_async(txn_scope))
    }

    fn get_timestamp_async_with_ctx(&self, ctx: &tidb_kv::Context, txn_scope: &str) -> TsFuture {
        self.track_ts_future(self.inner.get_timestamp_async_with_ctx(ctx, txn_scope))
    }

    fn get_low_resolution_timestamp_async(&self, txn_scope: &str) -> TsFuture {
        self.inner.get_low_resolution_timestamp_async(txn_scope)
    }

    fn set_low_resolution_timestamp_update_interval(
        &self,
        interval: std::time::Duration,
    ) -> Result<(), Error> {
        self.inner
            .set_low_resolution_timestamp_update_interval(interval)
    }

    fn validate_read_ts<'a>(
        &'a self,
        ctx: &'a tidb_kv::Context,
        read_ts: u64,
        is_stale_read: bool,
        txn_scope: &'a str,
    ) -> tidb_kv::kv::KvFuture<'a, ()> {
        self.inner
            .validate_read_ts(ctx, read_ts, is_stale_read, txn_scope)
    }

    // The stale read ts of `AS OF` expressions (`GetStaleTimestamp`): without this forward
    // the trait's default error makes `NOW()` in an `AS OF` fall back to the local clock.
    fn get_stale_timestamp(&self, txn_scope: &str, prev_second: u64) -> Result<u64, Error> {
        self.inner.get_stale_timestamp(txn_scope, prev_second)
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "unit tests: blocking waits on the test thread are fine"
)]
#[cfg(test)]
mod tests {
    use super::*;
    use futures::executor::block_on;

    struct FixedOracle(u64);

    impl Oracle for FixedOracle {
        fn get_timestamp_async(&self, _txn_scope: &str) -> TsFuture {
            let ts = self.0;
            Box::pin(async move { Ok(ts) })
        }

        fn get_low_resolution_timestamp_async(&self, _txn_scope: &str) -> TsFuture {
            let ts = self.0;
            Box::pin(async move { Ok(ts) })
        }

        fn get_stale_timestamp(&self, _txn_scope: &str, prev_second: u64) -> Result<u64, Error> {
            Ok(self.0 - ((prev_second * 1000) << 18))
        }
    }

    fn get(guards: &StartTsGuards, ts: u64) -> u64 {
        block_on(
            TrackedOracle::new(Arc::new(FixedOracle(ts)), guards.clone())
                .get_timestamp_async("global"),
        )
        .unwrap()
    }

    /// The session's oracle forwards `GetStaleTimestamp` (the stale TSO of `AS OF`
    /// expressions) to the store's oracle instead of the trait's default error, which made
    /// `NOW()` in an `AS OF` silently use the local clock.
    #[test]
    fn tracked_oracle_forwards_the_stale_timestamp() {
        let ts = 1_700_000_000_000_u64 << 18;
        let oracle = TrackedOracle::new(Arc::new(FixedOracle(ts)), StartTsGuards::default());
        assert_eq!(oracle.get_stale_timestamp("global", 0).unwrap(), ts);
        assert_eq!(
            oracle.get_stale_timestamp("global", 5).unwrap(),
            ts - (5000 << 18)
        );
    }

    #[test]
    fn clear_guards_prunes_only_when_dirty() {
        let tracker = MinStartTsTracker::new();
        let guards = StartTsGuards::default();
        guards.set_tracker(Arc::clone(&tracker));
        let listed = || {
            let list = guards.0.guards.lock();
            list.iter().map(|(t, _)| *t).collect::<Vec<_>>()
        };
        let dirty = || guards.0.dirty.load(Ordering::Acquire);
        let txn_ts = (1_700_000_000_000_u64 << 18) + 1;
        let stale_ts = txn_ts + (1 << 18);
        let late_ts = txn_ts + (2 << 18);

        // An explicit transaction registers its start_ts and retains it.
        guards.0.retained_txn_ts.store(txn_ts, Ordering::Release);
        {
            let _clear = guards.clear_on_drop();
            get(&guards, txn_ts);
        }
        assert_eq!(listed(), vec![txn_ts]);
        assert!(!dirty());

        // Not dirty and `keep` unchanged: the fast path must not prune. A guard slipped in
        // without marking the flag stays, which is how this test observes "no prune".
        let slipped = tracker.register(stale_ts).unwrap();
        guards.0.guards.lock().push((stale_ts, slipped));
        drop(guards.clear_on_drop());
        assert_eq!(listed(), vec![txn_ts, stale_ts]);

        // A late push through the oracle marks the flag, so the drop prunes back to the
        // retained transaction guard.
        {
            let _clear = guards.clear_on_drop();
            get(&guards, late_ts);
            assert!(dirty());
            assert_eq!(listed(), vec![txn_ts, stale_ts, late_ts]);
        }
        assert_eq!(listed(), vec![txn_ts]);
        assert!(!dirty());
        assert_eq!(tracker.active_count(), 1);
    }

    #[test]
    fn tracked_oracle_registers_real_tso_until_clear_and_skips_max_ts() {
        let tracker = MinStartTsTracker::new();
        let guards = StartTsGuards::default();
        guards.set_tracker(Arc::clone(&tracker));
        let tso = (1_700_000_000_000_u64 << 18) + 1;
        {
            let _clear = guards.clear_on_drop();
            assert_eq!(get(&guards, tso), tso);
            assert_eq!(tracker.active_count(), 1);
            assert_eq!(tracker.compute(tso + (1000 << 18), 86_400), tso);
        }
        assert_eq!(tracker.active_count(), 0);

        // The active transaction's start_ts outlives the statement, not the connection.
        guards.0.retained_txn_ts.store(tso, Ordering::Release);
        {
            let _clear = guards.clear_on_drop();
            assert_eq!(get(&guards, tso), tso);
        }
        assert_eq!(tracker.active_count(), 1);
        guards.clear();
        assert_eq!(tracker.active_count(), 0);

        {
            let _clear = guards.clear_on_drop();
            assert_eq!(get(&guards, u64::MAX), u64::MAX);
            assert_eq!(tracker.active_count(), 0);
        }
    }
}
