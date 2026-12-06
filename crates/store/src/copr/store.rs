//! go-file: pkg/store/copr/store.go
//!
//! `Store` wraps the TiKV store (the [`TiKVStore`] boundary, ADR 0008) and provides the
//! coprocessor client.

// kv.TiKV / TiFlash / TiDB keep their Go names (M-GONAME).
#![allow(non_upper_case_globals)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use tidb_base::errors::Error;
use tidb_base::kv::{StoreType, TiDB, TiFlash, TiKV};
use tidb_runtime::pool::ExecPool;

use super::coprocessor::CopClient;
use super::coprocessor_cache::{CoprCache, process_copr_cache};
use super::region_cache::{RegionCache, new_region_cache};
use super::tikv::{EndpointType, TiKVStore};

/// Store wraps tikv.KVStore and provides coprocessor utilities.
///
/// `coprCache` is the coprocessor cache (D07.4, exception A3), `None` when disabled; the
/// stores built by [`new_store`] share the process-wide cache (A3 spec §3.6).
/// `pool` is the N3 ExecPool the iterator's workers run on (M-GO); `None` runs them on the
/// current tokio runtime (tests).
pub struct Store<S: TiKVStore> {
    /// `kvStore.store`.
    pub kv_store: Arc<S>,
    pub(crate) copr_cache: Option<Arc<CoprCache>>,
    replica_read_seed: AtomicU32,
    pub(crate) numcpu: isize,
    pub(crate) pool: Option<ExecPool>,
    pub(crate) server_info_provider: Option<Arc<dyn tidb_kv::ServerInfoProvider>>,
}

/// NewStore creates a new store instance.
///
/// The coprocessor cache is the process-wide one, built once from
/// `config.GetGlobalConfig().TiKVClient.CoprCache` (Go calls `NewStore` once, with that
/// config; tidb-rs builds several stores and they share the cache, A3 spec §3.6). A cache
/// config error is returned by [`process_copr_cache`]; the driver checks it when it opens
/// the store, and a store built here after such an error has no cache. `pool` and `seed` are
/// the ExecPool and the replica-read seed (Go's `rand.Uint32()`).
// go: NewStore L2 (the cache is process-wide, A3 spec §3.6)
pub fn new_store<S: TiKVStore>(s: Arc<S>, pool: Option<ExecPool>, seed: u32) -> Store<S> {
    new_store_with_cache(s, process_copr_cache().ok().flatten(), pool, seed)
}

/// [`new_store`] with an explicit cache (`None`: no cache), for the driver and tests.
// glue: A3 spec §3.6 (the cache handle is passed in)
pub fn new_store_with_cache<S: TiKVStore>(
    s: Arc<S>,
    copr_cache: Option<Arc<CoprCache>>,
    pool: Option<ExecPool>,
    seed: u32,
) -> Store<S> {
    // Go creates these counters in `copr/metrics.InitMetricsVars` at startup.
    tidb_metrics::copr_cache_init_metrics();

    Store {
        kv_store: s,
        copr_cache,
        replica_read_seed: AtomicU32::new(seed),
        numcpu: std::thread::available_parallelism().map_or(1, |n| n.get()) as isize,
        pool,
        server_info_provider: None,
    }
}

impl<S: TiKVStore> Store<S> {
    /// Attaches an explicit [`tidb_kv::ServerInfoProvider`] for `kv.TiDB` coprocessor fanout.
    // glue: optional per-store ServerInfoProvider injection (falls back to global provider)
    pub fn with_server_info_provider(
        mut self,
        provider: Arc<dyn tidb_kv::ServerInfoProvider>,
    ) -> Self {
        self.server_info_provider = Some(provider);
        self
    }

    /// Returns the per-store [`tidb_kv::ServerInfoProvider`], if explicitly configured.
    // glue: accessor for optional per-store ServerInfoProvider
    pub fn server_info_provider(&self) -> Option<Arc<dyn tidb_kv::ServerInfoProvider>> {
        self.server_info_provider.as_ref().map(Arc::clone)
    }

    /// Close releases resources allocated for coprocessor. The cache is closed for every
    /// store sharing it (in Go the store and its cache are closed together at shutdown).
    // go: Store.Close L1
    pub fn close(&self) {
        if let Some(c) = &self.copr_cache {
            c.close();
        }
    }

    // go: Store.nextReplicaReadSeed L1
    fn next_replica_read_seed(&self) -> u32 {
        self.replica_read_seed
            .fetch_add(1, Ordering::SeqCst)
            .wrapping_add(1)
    }

    /// GetClient gets a client instance.
    // go: Store.GetClient L1
    pub fn get_client(self: &Arc<Self>) -> CopClient<S> {
        CopClient {
            store: self.clone(),
            replica_read_seed: self.next_replica_read_seed(),
        }
    }

    /// GetRegionCache returns the region cache instance.
    // go: kvStore.GetRegionCache L1
    pub fn get_region_cache(&self) -> RegionCache<S> {
        new_region_cache(self.kv_store.clone())
    }

    /// CheckVisibility checks if it is safe to read using given ts.
    // go: kvStore.CheckVisibility L1
    pub fn check_visibility(&self, start_time: u64) -> Result<(), Error> {
        self.kv_store.check_visibility(start_time)
    }
}

/// `DisaggregatedTiFlash` is not supported (TiFlash is DEF.MPP): TiFlash maps to `TiFlash`.
// go: getEndPointType L1
pub(crate) fn get_end_point_type(t: StoreType) -> EndpointType {
    match t {
        TiKV => EndpointType::TiKV,
        TiFlash => EndpointType::TiFlash,
        TiDB => EndpointType::TiDB,
        _ => EndpointType::TiKV,
    }
}
