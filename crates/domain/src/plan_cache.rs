//! go-file: pkg/domain/domain.go
//!
//! The instance plan cache of the domain (the plan-cache exception A3, spec §3.8): Go's
//! `InitInstancePlanCache`, `GetInstancePlanCache`, `planCacheMetricsAndVars` and
//! `planCacheEvictTrigger`.
//!
//! Mapping:
//! - The cache is the planner's (above this crate); Go's package variable
//!   `NewInstancePlanCache`, set by the planner's `init`, is [`set_new_instance_plan_cache`],
//!   called by whoever starts the domain before [`Domain::init_instance_plan_cache`].
//! - The two background loops run on the tokio runtime of the caller (N3 §3.7); without a
//!   runtime (tests) they are not started and the caller drives eviction itself.
//! - The limits are also applied right away by `SET GLOBAL` (A3 decision 5: Go takes up to
//!   15 s): the cache is registered with `tidb_sessionctx::context`, whose
//!   `apply_instance_plan_cache_limits` the variables' `SetGlobal` hooks call; the 15 s loop
//!   stays as in Go.
//! - The eviction period is Go's fixed 30 s (A3 decision 6: no variable).

use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use tidb_sessionctx::context::InstancePlanCache;

use crate::Domain;
use crate::syncer::wait_watch_true;

/// The constructor of the instance plan cache (`softMemLimit`, `hardMemLimit`).
pub type NewInstancePlanCacheFn = fn(i64, i64) -> Arc<dyn InstancePlanCache>;

/// `NewInstancePlanCache`: set by the planner (Go's `init` of `planner/core`).
static NEW_INSTANCE_PLAN_CACHE: OnceLock<NewInstancePlanCacheFn> = OnceLock::new();

/// Sets `domain.NewInstancePlanCache` (idempotent: the first setter wins, as there is one
/// implementation).
// glue: Go's package variable domain.NewInstancePlanCache, set by planner/core init
pub fn set_new_instance_plan_cache(f: NewInstancePlanCacheFn) {
    let _ = NEW_INSTANCE_PLAN_CACHE.set(f);
}

pub use tidb_sessionctx::context::{apply_instance_plan_cache_limits, instance_plan_cache_limits};

/// Applies the limit variables to `cache` if they changed (the first half of
/// `planCacheMetricsAndVars`'s tick).
// go-part: Domain.planCacheMetricsAndVars (update limits)
fn update_limits(cache: &dyn InstancePlanCache) {
    let (soft_limit, hard_limit) = instance_plan_cache_limits();
    let (cur_soft, cur_hard) = cache.get_limits();
    if cur_soft != soft_limit || cur_hard != hard_limit {
        cache.set_limits(soft_limit, hard_limit);
    }
}

impl Domain {
    /// Installs the control-plane runtime handle (`ControlRuntime`) used for lazy domain
    /// background tasks such as the instance plan cache loops, and starts them immediately if
    /// [`Domain::init_instance_plan_cache`] has already been called.
    // glue: install ControlRuntime handle for Domain background loops
    pub fn set_ctrl_handle(self: &Arc<Self>, handle: tokio::runtime::Handle) {
        *self.ctrl_handle.write() = Some(handle.clone());
        if self.instance_plan_cache.get().is_some() {
            self.spawn_plan_cache_loops(&handle);
        }
    }

    // glue: spawn instance plan cache background loops once on ControlRuntime
    fn spawn_plan_cache_loops(self: &Arc<Self>, handle: &tokio::runtime::Handle) {
        if self
            .plan_cache_loops_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let h_evict = handle.spawn(plan_cache_evict_trigger(Arc::downgrade(self)));
        let h_metrics = handle.spawn(plan_cache_metrics_and_vars(Arc::downgrade(self)));
        let mut handles = self.plan_cache_handles.lock();
        handles.push(h_evict);
        handles.push(h_metrics);
    }

    /// InitInstancePlanCache initializes the instance level plan cache for this Domain.
    /// Idempotent; a no-op when no constructor is registered. The background loops run on the
    /// configured control-plane runtime handle (`set_ctrl_handle`), falling back to the caller's
    /// tokio runtime only when no control handle was registered (standalone tests).
    // go: Domain.InitInstancePlanCache L2 (idempotent; loops prefer explicit ControlRuntime handle)
    pub fn init_instance_plan_cache(self: &Arc<Self>) {
        let Some(new) = NEW_INSTANCE_PLAN_CACHE.get() else {
            return;
        };
        self.instance_plan_cache.get_or_init(|| {
            let (soft_limit, hard_limit) = instance_plan_cache_limits();
            let cache = new(soft_limit, hard_limit);
            tidb_sessionctx::context::register_instance_plan_cache(&cache);
            cache
        });
        if let Some(ctrl) = self.ctrl_handle.read().as_ref().cloned() {
            self.spawn_plan_cache_loops(&ctrl);
        } else if let Ok(rt) = tokio::runtime::Handle::try_current() {
            self.spawn_plan_cache_loops(&rt);
        }
    }

    /// GetInstancePlanCache returns the instance level plan cache in this Domain (`None`
    /// before [`Domain::init_instance_plan_cache`]).
    // go: Domain.GetInstancePlanCache L1
    pub fn get_instance_plan_cache(&self) -> Option<Arc<dyn InstancePlanCache>> {
        self.instance_plan_cache.get().cloned()
    }
}

/// planCacheMetricsAndVars updates metrics and variables for Instance Plan Cache
/// periodically. Ends when the domain is closed or dropped (Go's `do.exit`).
// go: Domain.planCacheMetricsAndVars L2 (ends with the domain)
async fn plan_cache_metrics_and_vars(domain: Weak<Domain>) {
    let mut exit_rx = match domain.upgrade() {
        Some(d) => d.exit_tx.subscribe(),
        None => {
            tidb_base::log_info!("planCacheMetricsAndVars exited.");
            return;
        }
    };
    let mut ticker = tokio::time::interval(Duration::from_secs(15)); // 15s by default
    ticker.tick().await;
    loop {
        tokio::select! {
            biased;
            _ = wait_watch_true(&mut exit_rx) => {
                tidb_base::log_info!("planCacheMetricsAndVars exited.");
                return;
            }
            _ = ticker.tick() => {}
        }
        let Some(cache) = domain.upgrade().and_then(|d| d.get_instance_plan_cache()) else {
            tidb_base::log_info!("planCacheMetricsAndVars exited.");
            return;
        };
        // update limits
        update_limits(cache.as_ref());
        // update the metrics
        tidb_metrics::registry::get_plan_cache_instance_num_counter(true).set(cache.size() as f64);
        tidb_metrics::registry::get_plan_cache_instance_memory_usage(true)
            .set(cache.mem_usage() as f64);
    }
}

/// planCacheEvictTrigger triggers the plan cache eviction periodically. Ends when the
/// domain is closed or dropped (Go's `do.exit`).
// go: Domain.planCacheEvictTrigger L2 (ends with the domain)
async fn plan_cache_evict_trigger(domain: Weak<Domain>) {
    let mut exit_rx = match domain.upgrade() {
        Some(d) => d.exit_tx.subscribe(),
        None => {
            tidb_base::log_info!("planCacheEvictTrigger exited.");
            return;
        }
    };
    let mut ticker = tokio::time::interval(Duration::from_secs(30)); // 30s by default
    ticker.tick().await;
    loop {
        tokio::select! {
            biased;
            _ = wait_watch_true(&mut exit_rx) => {
                tidb_base::log_info!("planCacheEvictTrigger exited.");
                return;
            }
            _ = ticker.tick() => {}
        }
        let Some(cache) = domain.upgrade().and_then(|d| d.get_instance_plan_cache()) else {
            tidb_base::log_info!("planCacheEvictTrigger exited.");
            return;
        };
        // trigger the eviction: on the blocking pool, it walks every shard (N3 §3.7)
        let begin = Instant::now();
        let c = Arc::clone(&cache);
        let Ok((detail_info, num_evicted)) = tokio::task::spawn_blocking(move || c.evict()).await
        else {
            continue;
        };
        tidb_metrics::registry::get_plan_cache_instance_evict().set(num_evicted as f64);
        if num_evicted > 0 {
            tidb_base::log_info!(
                "instance plan eviction",
                "detail" => &detail_info,
                "num_evicted" => num_evicted as i64,
                "time_spent" => begin.elapsed(),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_base::Error;
    use tidb_kv::kv::{Client, KvFuture, Snapshot, Storage, Transaction, TxnOption};
    use tidb_kv::version::Version;

    struct DummyStorage;

    impl Storage for DummyStorage {
        fn begin<'a>(&'a self, _: &'a [TxnOption]) -> KvFuture<'a, Box<dyn Transaction>> {
            unimplemented!()
        }
        fn get_snapshot(&self, _: Version) -> Arc<dyn Snapshot> {
            unimplemented!()
        }
        fn get_client(&self) -> Arc<dyn Client> {
            unimplemented!()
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

    struct DummyPlanCache {
        limits: parking_lot::Mutex<(i64, i64)>,
    }

    impl InstancePlanCache for DummyPlanCache {
        fn evict(&self) -> (String, usize) {
            (String::new(), 0)
        }
        fn size(&self) -> i64 {
            0
        }
        fn mem_usage(&self) -> i64 {
            0
        }
        fn get_limits(&self) -> (i64, i64) {
            *self.limits.lock()
        }
        fn set_limits(&self, soft: i64, hard: i64) {
            *self.limits.lock() = (soft, hard);
        }
        fn delete_all(&self) -> usize {
            0
        }
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }

    fn new_dummy_cache(soft: i64, hard: i64) -> Arc<dyn InstancePlanCache> {
        Arc::new(DummyPlanCache {
            limits: parking_lot::Mutex::new((soft, hard)),
        })
    }

    #[test]
    fn plan_cache_loops_spawn_on_ctrl_handle_and_exit_on_domain_close() {
        set_new_instance_plan_cache(new_dummy_cache);

        let ctrl_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let exec_rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let domain = Arc::new(crate::new_domain(Arc::new(DummyStorage)));
        domain.set_ctrl_handle(ctrl_rt.handle().clone());

        // Initialize from `exec_rt`: tasks must land on `ctrl_rt`, NOT `exec_rt`.
        exec_rt.block_on(async {
            domain.init_instance_plan_cache();
        });
        assert!(domain.plan_cache_loops_started.load(Ordering::Acquire));
        assert_eq!(domain.plan_cache_handles.lock().len(), 2);

        // Shut down `exec_rt` completely before `domain.close()` on `ctrl_rt`.
        drop(exec_rt);

        ctrl_rt.block_on(async {
            domain.close().await;
        });
        assert!(domain.plan_cache_handles.lock().is_empty());
    }
}
