//! Integration tests for `Domain::init_domain_sys_vars` (`pkg/domain/domain_sysvars.go`):
//! the `hook_state::SetLowResolutionTSOUpdateInterval` and `hook_state::GetExternalTimestamp`
//! wiring.
//!
//! These hooks are process-global and every domain construction overwrites them, so the tests
//! live in their own test binary: no other test in this process builds a domain, and the tests
//! here are serialized by `HOOK_TEST_LOCK`.
#![expect(
    clippy::disallowed_methods,
    reason = "test code: blocking waits on the test thread are fine"
)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tidb_base::Error;
use tidb_domain::new_domain;
use tidb_kv::Context;
use tidb_kv::kv::{Client, KvFuture, Oracle, Snapshot, Storage, Transaction, TsFuture, TxnOption};
use tidb_kv::version::{Version, new_version};
use tidb_sessionctx::variable::session::{GlobalVarAccessor, SessionVars};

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
    let sv =
        tidb_sessionctx::variable::variable::get_sys_var("tidb_low_resolution_tso_update_interval")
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
    let domain = Arc::new(new_domain(store));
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
    domain.set_ctrl_handle(ctrl_rt.handle().clone());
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
    *tidb_sessionctx::variable::hook_state::SetLowResolutionTSOUpdateInterval.write() = prev_tso;
}
