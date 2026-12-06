//! go-file: pkg/domain/domain_sysvars.go
//!
//! Domain-level system variable callbacks (`pkg/domain/domain_sysvars.go`).
//!
//! [`Domain::init_domain_sys_vars`] registers `hook_state::SetLowResolutionTSOUpdateInterval`
//! ([`Domain::set_low_resolution_tso_update_interval`]) and `hook_state::GetExternalTimestamp`
//! ([`Domain::get_external_timestamp`]); the remaining `domain_sysvars.go` hooks belong to the
//! domain block (D06.5) Part 2c. `SetExternalTimestamp` writes PD and stays fenced on the
//! read-only node.

use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use tidb_base::Error;
use tidb_kv::kv::Storage;

use crate::Domain;

// glue: applies `SetLowResolutionTimestampUpdateInterval` when `store.get_oracle()` exists
pub(crate) fn set_low_resolution_tso_update_interval_on_store(
    store: &dyn Storage,
    interval: Duration,
) -> Result<(), Error> {
    if let Some(oracle) = store.get_oracle() {
        oracle.set_low_resolution_timestamp_update_interval(interval)?;
    }
    Ok(())
}

// glue: runs `store.GetOracle().GetExternalTimestamp(ctx)` for the synchronous sysvar hook
pub(crate) fn get_external_timestamp_on_store(
    store: &dyn Storage,
    ctrl: Option<tokio::runtime::Handle>,
) -> Result<u64, Error> {
    let Some(oracle) = store.get_oracle() else {
        return Err(tidb_base::errors::new(
            "GetExternalTimestamp: the store has no oracle",
        ));
    };
    wait_on_ctrl_runtime(oracle.get_external_timestamp(), ctrl)
}

/// Registers `hook_state::GetExternalTimestamp` (Go `variable.GetExternalTimestamp`) to read
/// through `store`'s oracle, with the request run on the runtime `ctrl` names. The domain
/// registers it in [`Domain::init_domain_sys_vars`]; the server binary also registers it over
/// its control-plane store when it runs without a domain, since the hook is called by every
/// `@@global.tidb_external_ts` read (Go always has a domain).
// glue: shared GetExternalTimestamp registration (Domain.initDomainSysVars and the domain-less server)
pub fn register_get_external_timestamp(
    store: std::sync::Weak<dyn Storage>,
    ctrl: impl Fn() -> Option<tokio::runtime::Handle> + Send + Sync + 'static,
) {
    let get_ext: Arc<dyn Fn() -> Result<u64, Error> + Send + Sync> = Arc::new(move || {
        let Some(store) = store.upgrade() else {
            return Err(tidb_base::errors::new(
                "GetExternalTimestamp: the store is closed",
            ));
        };
        get_external_timestamp_on_store(&*store, ctrl())
    });
    *tidb_sessionctx::variable::hook_state::GetExternalTimestamp.write() = Some(get_ext);
}

/// Waits for `fut` from synchronous code, which may itself run on a runtime worker (the
/// sysvar `GetGlobal` hooks are synchronous, as in Go where the goroutine blocks on the PD
/// RPC). The future runs on the control-plane runtime (`ctrl`), where the domain store's PD
/// connections live; without one (a domain that was never started), or when the caller is
/// itself on the control runtime (waiting there would park one of its own workers on its own
/// work), it runs on a scoped thread with its own current-thread runtime.
///
/// Cost versus Go: the caller's OS thread blocks for the whole request, where Go parks only a
/// goroutine. During a PD leader change the fork's PD client retries for about 5 s or more
/// before it answers, so one session thread can be held that long. That is accepted because
/// only `@@global.tidb_external_ts` reads take this path, and they are rare.
// glue: sync-over-async bridge for a blocking Go call made from a synchronous hook
fn wait_on_ctrl_runtime<T: Send + 'static>(
    fut: BoxFuture<'static, Result<T, Error>>,
    ctrl: Option<tokio::runtime::Handle>,
) -> Result<T, Error> {
    let on_ctrl = |ctrl: &tokio::runtime::Handle| {
        tokio::runtime::Handle::try_current().is_ok_and(|cur| cur.id() == ctrl.id())
    };
    if let Some(ctrl) = ctrl.filter(|ctrl| !on_ctrl(ctrl)) {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        ctrl.spawn(async move {
            let _ = tx.send(fut.await);
        });
        return rx.recv().unwrap_or_else(|_| {
            Err(tidb_base::errors::new(
                "GetExternalTimestamp: the control runtime dropped the request",
            ))
        });
    }
    std::thread::scope(|s| {
        s.spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| tidb_base::errors::new(e.to_string()))?
                .block_on(fut)
        })
        .join()
        .unwrap_or_else(|p| std::panic::resume_unwind(p))
    })
}

impl Domain {
    /// Initializes domain-bound global system variable callbacks (`variable.SetLowResolutionTSOUpdateInterval`).
    ///
    /// Uses a `Weak` reference to `self.store` so closing and dropping the domain releases
    /// storage handles cleanly without reference cycles.
    // go: Domain.initDomainSysVars L2 (registers SetLowResolutionTSOUpdateInterval and GetExternalTimestamp; SetExternalTimestamp is a PD write fenced on the read-only node; remaining domain sysvar hooks deferred to D06.5 Part 2c)
    pub fn init_domain_sys_vars(&self) {
        let store = self.store();
        let ctrl_slot = Arc::clone(&self.ctrl_handle);
        register_get_external_timestamp(Arc::downgrade(&store), move || ctrl_slot.read().clone());
        let weak_store = Arc::downgrade(&store);
        let cb: Arc<dyn Fn(Duration) -> Result<(), Error> + Send + Sync> =
            Arc::new(move |interval: Duration| {
                let Some(store) = weak_store.upgrade() else {
                    return Ok(());
                };
                set_low_resolution_tso_update_interval_on_store(&*store, interval)
            });
        *tidb_sessionctx::variable::hook_state::SetLowResolutionTSOUpdateInterval.write() =
            Some(cb);
    }

    /// Reads the cluster's external timestamp from PD (`@@global.tidb_external_ts`).
    // go: Domain.getExternalTimestamp L1
    pub fn get_external_timestamp(&self) -> Result<u64, Error> {
        let ctrl = self.ctrl_handle.read().clone();
        get_external_timestamp_on_store(&*self.store(), ctrl)
    }

    /// Updates `tidb_low_resolution_tso_update_interval` on this domain's store oracle.
    // go: Domain.setLowResolutionTSOUpdateInterval L1
    pub fn set_low_resolution_tso_update_interval(&self, interval: Duration) -> Result<(), Error> {
        let store = self.store();
        set_low_resolution_tso_update_interval_on_store(&*store, interval)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};

    use tidb_kv::Context;
    use tidb_kv::kv::{Client, KvFuture, Oracle, Snapshot, Transaction, TsFuture, TxnOption};
    use tidb_kv::version::{Version, new_version};
    use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

    use super::*;
    use crate::new_domain;

    struct DummyClient;
    impl Client for DummyClient {
        fn send(
            &self,
            _: &Context,
            _: &tidb_kv::kv::Request,
            _: Option<tidb_kv::kv::OptionValue>,
            _: &tidb_kv::kv::ClientSendOption,
        ) -> Box<dyn tidb_kv::kv::Response> {
            unreachable!()
        }
        fn is_request_type_supported(&self, _: i64, _: i64) -> bool {
            false
        }
    }

    struct DummySnap;
    impl tidb_kv::kv::Getter for DummySnap {
        fn get<'a>(
            &'a self,
            _: &'a Context,
            _: &'a tidb_kv::Key,
            _: &'a [tidb_kv::kv::GetOption],
        ) -> KvFuture<'a, tidb_kv::kv::ValueEntry> {
            Box::pin(async { Err(tidb_base::errors::new("unused")) })
        }
    }
    impl tidb_kv::kv::Retriever for DummySnap {
        fn iter<'a: 'f, 'f>(
            &'a self,
            _: &'f tidb_kv::Key,
            _: &'f tidb_kv::Key,
        ) -> KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
            Box::pin(async { Err(tidb_base::errors::new("unused")) })
        }
        fn iter_reverse<'a: 'f, 'f>(
            &'a self,
            _: &'f tidb_kv::Key,
            _: &'f tidb_kv::Key,
        ) -> KvFuture<'f, Box<dyn tidb_kv::kv::Iterator + 'a>> {
            Box::pin(async { Err(tidb_base::errors::new("unused")) })
        }
    }
    impl tidb_kv::kv::BatchGetter for DummySnap {
        fn batch_get<'a>(
            &'a self,
            _: &'a Context,
            _: &'a [tidb_kv::Key],
            _: &'a [tidb_kv::kv::BatchGetOption],
        ) -> KvFuture<'a, std::collections::HashMap<Vec<u8>, tidb_kv::kv::ValueEntry>> {
            Box::pin(async { Ok(Default::default()) })
        }
    }
    impl Snapshot for DummySnap {
        fn set_option(&self, _: isize, _: tidb_kv::kv::OptionValue) {}
    }

    struct SpyOracle {
        last_interval_ms: AtomicU64,
        external_ts: AtomicU64,
    }
    impl Oracle for SpyOracle {
        fn get_timestamp_async(&self, _: &str) -> TsFuture {
            Box::pin(async { Ok(1) })
        }
        fn get_low_resolution_timestamp_async(&self, _: &str) -> TsFuture {
            Box::pin(async { Ok(1) })
        }
        fn set_low_resolution_timestamp_update_interval(
            &self,
            interval: Duration,
        ) -> Result<(), Error> {
            if interval.is_zero() {
                return Err(tidb_base::errors::new("updateInterval must be > 0"));
            }
            self.last_interval_ms
                .store(interval.as_millis() as u64, Ordering::SeqCst);
            Ok(())
        }
        fn get_external_timestamp(&self) -> TsFuture {
            let ts = self.external_ts.load(Ordering::SeqCst);
            Box::pin(async move {
                if ts == u64::MAX {
                    return Err(tidb_base::errors::new("[pd]external timestamp unavailable"));
                }
                // Yield once so the wait really crosses a runtime turn.
                tokio::task::yield_now().await;
                Ok(ts)
            })
        }
    }

    struct OracleStore {
        oracle: Arc<SpyOracle>,
    }
    impl Storage for OracleStore {
        fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            Box::pin(async { Err(tidb_base::errors::new("unused")) })
        }
        fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
            Arc::new(DummySnap)
        }
        fn get_client(&self) -> Arc<dyn Client> {
            Arc::new(DummyClient)
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            "oracle-test".to_owned()
        }
        fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
            Box::pin(async { Ok(new_version(1)) })
        }
        fn name(&self) -> String {
            "oracle-test".to_owned()
        }
        fn describe(&self) -> String {
            "oracle-test".to_owned()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
        fn get_oracle(&self) -> Option<Arc<dyn Oracle>> {
            Some(Arc::clone(&self.oracle) as Arc<dyn Oracle>)
        }
    }

    struct NoopVarsAccessor;
    impl GlobalVarAccessor for NoopVarsAccessor {
        fn get_global_sys_var(&self, name: &str) -> Result<String, Error> {
            Ok(tidb_sessionctx::variable::variable::get_sys_var(name)
                .map(|v| v.value.clone())
                .unwrap_or_default())
        }
        fn set_global_sys_var_only(&mut self, _: &str, _: &str, _: bool) -> Result<(), Error> {
            Ok(())
        }
        fn get_tidb_table_value(&self, _: &str) -> Result<String, Error> {
            Err(tidb_base::errors::new("empty"))
        }
        fn set_tidb_table_value(&mut self, _: &str, _: &str, _: &str) -> Result<(), Error> {
            Ok(())
        }
    }

    static HOOK_TEST_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn init_domain_sys_vars_wires_set_low_resolution_tso_update_interval() {
        let _guard = HOOK_TEST_LOCK.lock().unwrap();
        let prev_cb = tidb_sessionctx::variable::hook_state::SetLowResolutionTSOUpdateInterval
            .read()
            .clone();

        let oracle = Arc::new(SpyOracle {
            last_interval_ms: AtomicU64::new(0),
            external_ts: AtomicU64::new(0),
        });
        let store: Arc<dyn Storage> = Arc::new(OracleStore {
            oracle: Arc::clone(&oracle),
        });
        let domain = new_domain(store);

        let mut vars = SessionVars::new(Box::new(NoopVarsAccessor));
        let sv = tidb_sessionctx::variable::variable::get_sys_var(
            "tidb_low_resolution_tso_update_interval",
        )
        .unwrap();
        sv.set_global_from_hook(&mut vars, "1250", false).unwrap();
        assert_eq!(oracle.last_interval_ms.load(Ordering::SeqCst), 1250);

        domain
            .set_low_resolution_tso_update_interval(Duration::from_millis(750))
            .unwrap();
        assert_eq!(oracle.last_interval_ms.load(Ordering::SeqCst), 750);

        *tidb_sessionctx::variable::hook_state::SetLowResolutionTSOUpdateInterval.write() = prev_cb;
    }

    #[test]
    fn init_domain_sys_vars_wires_get_external_timestamp() {
        let _guard = HOOK_TEST_LOCK.lock().unwrap();
        let prev_ext = tidb_sessionctx::variable::hook_state::GetExternalTimestamp
            .write()
            .take();
        let prev_tso = tidb_sessionctx::variable::hook_state::SetLowResolutionTSOUpdateInterval
            .read()
            .clone();

        let oracle = Arc::new(SpyOracle {
            last_interval_ms: AtomicU64::new(0),
            external_ts: AtomicU64::new(19980613),
        });
        let store: Arc<dyn Storage> = Arc::new(OracleStore {
            oracle: Arc::clone(&oracle),
        });
        let domain = new_domain(store);
        assert!(
            tidb_sessionctx::variable::hook_state::GetExternalTimestamp
                .read()
                .is_some()
        );

        let sv = tidb_sessionctx::variable::variable::get_sys_var("tidb_external_ts").unwrap();
        let mut vars = SessionVars::new(Box::new(NoopVarsAccessor));
        // No control runtime yet: the read runs on a scoped thread.
        assert_eq!(sv.get_global_from_hook(&mut vars).unwrap(), "19980613");

        // With the control runtime set, the read runs there, also when the caller is itself a
        // current-thread runtime worker.
        let ctrl_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        *domain.ctrl_handle.write() = Some(ctrl_rt.handle().clone());
        oracle.external_ts.store(42, Ordering::SeqCst);
        let data_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let got = data_rt.block_on(async {
            let mut vars = SessionVars::new(Box::new(NoopVarsAccessor));
            sv.get_global_from_hook(&mut vars)
        });
        assert_eq!(got.unwrap(), "42");
        assert_eq!(domain.get_external_timestamp().unwrap(), 42);

        // Called on the control runtime's only worker: without the guard the worker would
        // wait for a task queued behind itself and never return.
        oracle.external_ts.store(7, Ordering::SeqCst);
        let (tx, rx) = std::sync::mpsc::channel();
        let sv_on_ctrl = sv.clone();
        ctrl_rt.spawn(async move {
            let mut vars = SessionVars::new(Box::new(NoopVarsAccessor));
            let _ = tx.send(sv_on_ctrl.get_global_from_hook(&mut vars));
        });
        let got = rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the hook must not wait on its own control-runtime worker");
        assert_eq!(got.unwrap(), "7");

        // The oracle error reaches the statement unchanged.
        oracle.external_ts.store(u64::MAX, Ordering::SeqCst);
        assert_eq!(
            sv.get_global_from_hook(&mut vars).unwrap_err().to_string(),
            "[pd]external timestamp unavailable"
        );

        drop(domain);
        *tidb_sessionctx::variable::hook_state::GetExternalTimestamp.write() = prev_ext;
        *tidb_sessionctx::variable::hook_state::SetLowResolutionTSOUpdateInterval.write() =
            prev_tso;
    }
}
