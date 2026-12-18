//! Cluster TiDB server endpoint discovery interface (N0 rank 5, interface inversion for
//! `D07.2-1` / `D06.5` `infosync.GetAllServerInfo`).
//!
//! `tidb-store` (rank 11) needs the list of TiDB servers for `kv.TiDB` coprocessor fanout
//! (`buildTiDBMemCopTasks`), while `InfoSyncer` lives in `tidb-domain` (rank 12). Defining
//! [`ServerInfoProvider`] here keeps the crate layering acyclic (N0 §4 rule 2).

use std::sync::{Arc, RwLock};

use crate::kv::KvFuture;

/// Minimal per-TiDB-node routing metadata returned by [`ServerInfoProvider`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TiDBServerEndpoint {
    pub ddl_id: String,
    pub ip: String,
    pub status_port: u32,
    pub server_id: u64,
}

/// Async provider for discovering all TiDB server endpoints registered in `/tidb/server/info`.
///
/// Implemented by `tidb_domain::infosync::InfoSyncer` (and PoC cluster adapters during the
/// transition period).
pub trait ServerInfoProvider: Send + Sync {
    /// Returns all currently registered TiDB server endpoints.
    // glue: interface inversion for infosync.GetAllServerInfo (N0 §4 rule 2)
    fn get_all_server_info(&self) -> KvFuture<'_, Vec<TiDBServerEndpoint>>;
}

static GLOBAL_SERVER_INFO_PROVIDER: RwLock<Option<Arc<dyn ServerInfoProvider>>> = RwLock::new(None);

/// Registers the process-global fallback [`ServerInfoProvider`] (mirrors Go's `globalInfoSyncer`).
// glue: process-wide fallback hook for infosync.GetAllServerInfo
pub fn set_global_server_info_provider(provider: Arc<dyn ServerInfoProvider>) {
    let mut guard = GLOBAL_SERVER_INFO_PROVIDER
        .write()
        .unwrap_or_else(|e| e.into_inner());
    *guard = Some(provider);
}

/// Clears the process-global fallback [`ServerInfoProvider`].
// glue: clears global ServerInfoProvider hook (shutdown / tests)
pub fn clear_global_server_info_provider() {
    let mut guard = GLOBAL_SERVER_INFO_PROVIDER
        .write()
        .unwrap_or_else(|e| e.into_inner());
    *guard = None;
}

/// Returns the registered process-global [`ServerInfoProvider`], if any.
// glue: reads process-wide fallback ServerInfoProvider hook
pub fn global_server_info_provider() -> Option<Arc<dyn ServerInfoProvider>> {
    let guard = GLOBAL_SERVER_INFO_PROVIDER
        .read()
        .unwrap_or_else(|e| e.into_inner());
    guard.as_ref().map(Arc::clone)
}

#[expect(
    clippy::disallowed_methods,
    reason = "unit tests: blocking waits on the test thread are fine"
)]
#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    static GLOBAL_HOOK_LOCK: Mutex<()> = Mutex::new(());

    struct DummyProvider(Vec<TiDBServerEndpoint>);

    impl ServerInfoProvider for DummyProvider {
        fn get_all_server_info(&self) -> KvFuture<'_, Vec<TiDBServerEndpoint>> {
            let endpoints = self.0.clone();
            Box::pin(async move { Ok(endpoints) })
        }
    }

    #[test]
    fn global_provider_set_get_clear() {
        let _guard = GLOBAL_HOOK_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        clear_global_server_info_provider();
        assert!(global_server_info_provider().is_none());

        let ep = TiDBServerEndpoint {
            ddl_id: "node-1".to_owned(),
            ip: "127.0.0.1".to_owned(),
            status_port: 10080,
            server_id: 42,
        };
        set_global_server_info_provider(Arc::new(DummyProvider(vec![ep.clone()])));
        let provider = global_server_info_provider().expect("provider registered");
        let got = futures::executor::block_on(provider.get_all_server_info()).unwrap();
        assert_eq!(got, vec![ep]);

        clear_global_server_info_provider();
        assert!(global_server_info_provider().is_none());
    }
}
