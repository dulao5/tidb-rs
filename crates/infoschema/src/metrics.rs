//! go-file: pkg/infoschema/metrics.go
//!
//! The metrics hook of infoschema v2's table cache: hits, misses and evictions in
//! `tidb_domain_infoschema_v2_cache{type}`, the cache's size and capacity in
//! `tidb_domain_infoschema_v2_cache_size` / `_limit`.

use tidb_metrics::InfoSchemaV2CacheMetrics;

use crate::sieve::SieveStatusHook;

/// Go `sieveStatusHookImpl`: the counters and gauges are held in
/// [`InfoSchemaV2CacheMetrics`].
pub struct SieveStatusHookImpl {
    metrics: InfoSchemaV2CacheMetrics,
}

/// Go `newSieveStatusHookImpl`: creates the `evict`, `hit` and `miss` children.
// go: newSieveStatusHookImpl L1
pub fn new_sieve_status_hook_impl() -> SieveStatusHookImpl {
    SieveStatusHookImpl {
        metrics: InfoSchemaV2CacheMetrics::new(),
    }
}

impl SieveStatusHook for SieveStatusHookImpl {
    // go: sieveStatusHookImpl.onHit L1
    fn on_hit(&self) {
        self.metrics.hit();
    }

    // go: sieveStatusHookImpl.onMiss L1
    fn on_miss(&self) {
        self.metrics.miss();
    }

    // go: sieveStatusHookImpl.onEvict L1
    fn on_evict(&self) {
        self.metrics.evict();
    }

    // go: sieveStatusHookImpl.onUpdateSize L1
    fn on_update_size(&self, size: u64) {
        self.metrics.set_size(size);
    }

    // go: sieveStatusHookImpl.onUpdateLimit L2 (A3: tidb_schema_cache_size=0 uses u64::MAX internally for unbounded cache, report 0 to match Go)
    fn on_update_limit(&self, limit: u64) {
        let metric_limit = if limit == u64::MAX { 0 } else { limit };
        self.metrics.set_limit(metric_limit);
    }
}
