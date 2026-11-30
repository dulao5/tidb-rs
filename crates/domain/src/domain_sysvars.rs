//! go-file: pkg/domain/domain_sysvars.go
//!
//! Domain-level system variable callbacks (`pkg/domain/domain_sysvars.go`).
//!
//! Part 2c wires [`Domain::init_domain_sys_vars`] and [`Domain::set_low_resolution_tso_update_interval`]
//! to `hook_state::SetLowResolutionTSOUpdateInterval`; the remaining `domain_sysvars.go`
//! hooks belong to `D06.5` Part 2c.

use std::sync::Arc;
use std::time::Duration;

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

impl Domain {
    /// Initializes domain-bound global system variable callbacks (`variable.SetLowResolutionTSOUpdateInterval`).
    ///
    /// Uses a `Weak` reference to `self.store` so closing and dropping the domain releases
    /// storage handles cleanly without reference cycles.
    // go: Domain.initDomainSysVars L2 (registers SetLowResolutionTSOUpdateInterval; remaining domain sysvar hooks deferred to D06.5 Part 2c)
    pub fn init_domain_sys_vars(&self) {
        let store = self.store();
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
}
