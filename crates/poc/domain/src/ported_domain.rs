//! The ported domain (`tidb-domain`, block D06.5 part 1) driven by this crate's sync loop
//! (VS1 plan §4.1): every reload of the PoC schema also reloads the ported domain's
//! InfoSchema at the same timestamp, so both see the same schema version. The new stack's
//! sessions plan with the ported InfoSchema.
//!
//! [`PocStorage`] embeds [`tidb_store::driver::TikvStore`] constructed from
//! [`KvClient::store_driver`] (sharing the same `client-rust` client and `SafePointCache` with
//! zero extra connections) and delegates `get_snapshot` and `mvcc_storage` directly to
//! `TikvStore`, so schema loads and MDL scans run over streaming `TikvSnapshot` / `TikvScanner`
//! with full `MetaReadPolicy` control-plane options, per-attempt `TiKVClientReadTimeout`, and
//! real MVCC commit timestamps for schema diffs.

use std::sync::Arc;
use std::time::Duration;

use poc_kv::KvClient;
use tidb_base::Error;
use tidb_base::blocked::blocked;
use tidb_kv::Context;
use tidb_kv::kv::{
    Client, KvFuture, MvccStorage, OptionValue, Oracle, Snapshot, Storage, Transaction, TxnOption,
};
use tidb_kv::version::{Version, new_version};

fn kv_err(e: poc_kv::Error) -> Error {
    if let Some(base) = e.as_tidb_error() {
        return base.clone();
    }
    tidb_base::errors::new(e.to_string())
}

/// `kv.Storage` delegating snapshots to an embedded [`tidb_store::driver::TikvStore`].
pub struct PocStorage {
    kv: KvClient,
    store: tidb_store::driver::TikvStore,
}

impl PocStorage {
    /// Builds [`PocStorage`] over `kv`, panicking if initializing the embedded store driver fails.
    pub fn new(kv: KvClient) -> PocStorage {
        Self::try_new(kv).expect("construct embedded TikvStore from KvClient")
    }

    /// Fallible constructor sharing `kv`'s underlying `client-rust` client and `SafePointCache`.
    pub fn try_new(kv: KvClient) -> crate::Result<PocStorage> {
        let store = kv.store_driver()?;
        Ok(PocStorage { kv, store })
    }
}

impl Storage for PocStorage {
    fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
        Box::pin(async {
            Err(blocked(
                "D07.1",
                "transactions of the ported domain's store",
            ))
        })
    }
    fn get_snapshot(&self, ver: Version) -> Arc<dyn Snapshot> {
        self.store.get_snapshot(ver)
    }
    /// Schema loading sends no coprocessor requests; a client that answers every request
    /// with an error, so a caller that does reach it fails instead of panicking.
    fn get_client(&self) -> Arc<dyn Client> {
        Arc::new(NoCoprClient)
    }
    fn close(&self) -> Result<(), Error> {
        Ok(())
    }
    fn uuid(&self) -> String {
        "poc-kv".to_owned()
    }
    fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
        Box::pin(async move { Ok(new_version(self.kv.current_ts().await.map_err(kv_err)?)) })
    }
    fn name(&self) -> String {
        "poc-kv".to_owned()
    }
    fn describe(&self) -> String {
        "the PoC's TiKV client delegating snapshots to TikvStore".to_owned()
    }
    fn get_min_safe_ts(&self, txn_scope: &str) -> u64 {
        self.store.get_min_safe_ts(txn_scope)
    }
    fn get_oracle(&self) -> Option<Arc<dyn Oracle>> {
        Storage::get_oracle(&self.store)
    }
    fn mvcc_storage(&self) -> Option<&dyn MvccStorage> {
        self.store.mvcc_storage()
    }
}

/// The coprocessor client of [`PocStorage`]: every request fails.
struct NoCoprClient;

impl Client for NoCoprClient {
    fn send(
        &self,
        _: &Context,
        _: &tidb_kv::kv::Request,
        _: Option<OptionValue>,
        _: &tidb_kv::kv::ClientSendOption,
    ) -> Box<dyn tidb_kv::kv::Response> {
        Box::new(FailedResponse)
    }
    fn is_request_type_supported(&self, _: i64, _: i64) -> bool {
        false
    }
}

/// The response of [`NoCoprClient`]: its first `Next` is the error.
struct FailedResponse;

impl tidb_kv::kv::Response for FailedResponse {
    fn next<'a>(
        &'a mut self,
        _: &'a Context,
    ) -> KvFuture<'a, Option<Box<dyn tidb_kv::kv::ResultSubset>>> {
        Box::pin(async {
            Err(blocked(
                "D07.1",
                "coprocessor requests through the ported domain's store",
            ))
        })
    }
    fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

/// The ported domain over the PoC's TiKV client (default 45 s schema lease, matching Go).
pub fn new_ported_domain(kv: KvClient) -> Arc<tidb_domain::Domain> {
    Arc::new(tidb_domain::new_domain(Arc::new(PocStorage::new(kv))))
}

/// The ported domain over the PoC's TiKV client with an explicit `--lease` duration.
pub fn new_ported_domain_with_lease(
    kv: KvClient,
    schema_lease: Duration,
) -> Arc<tidb_domain::Domain> {
    Arc::new(tidb_domain::new_domain_with_lease(
        Arc::new(PocStorage::new(kv)),
        schema_lease,
    ))
}

/// The ported domain if the new stack is on (`SyncConfig::ported_domain`), else none: with
/// `--new-stack=off` the sync loop does exactly what it did before the new stack existed.
pub(crate) fn ported_domain_if(
    enabled: bool,
    make: impl FnOnce() -> Arc<tidb_domain::Domain>,
) -> Option<Arc<tidb_domain::Domain>> {
    enabled.then(make)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_kv::kv::Response as _;

    /// `--new-stack=off` (the default): no ported domain is built, so the PoC reload never
    /// waits on it.
    #[test]
    fn off_mode_creates_no_ported_domain() {
        let cfg = crate::SyncConfig::new(
            vec![],
            crate::ServerInfo::new("127.0.0.1".into(), 4000, 10080),
            Default::default(),
        );
        assert!(!cfg.ported_domain, "off by default");
        assert!(ported_domain_if(cfg.ported_domain, || unreachable!("not built")).is_none());
        let store: Arc<dyn Storage> = Arc::new(StubStore);
        assert!(ported_domain_if(true, || Arc::new(tidb_domain::new_domain(store))).is_some());
    }

    /// The store's coprocessor client fails a request instead of panicking.
    #[test]
    fn coprocessor_client_errors() {
        let c = NoCoprClient;
        assert!(!c.is_request_type_supported(0, 0));
        let mut r = FailedResponse;
        let ctx = Context::background();
        assert!(futures::executor::block_on(r.next(&ctx)).is_err());
    }

    struct StubStore;

    impl Storage for StubStore {
        fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            unimplemented!()
        }
        fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
            unimplemented!()
        }
        fn get_client(&self) -> Arc<dyn Client> {
            Arc::new(NoCoprClient)
        }
        fn close(&self) -> Result<(), Error> {
            Ok(())
        }
        fn uuid(&self) -> String {
            String::new()
        }
        fn current_version<'a>(&'a self, _: &'a str) -> KvFuture<'a, Version> {
            unimplemented!()
        }
        fn name(&self) -> String {
            String::new()
        }
        fn describe(&self) -> String {
            String::new()
        }
        fn get_min_safe_ts(&self, _: &str) -> u64 {
            0
        }
    }
}
