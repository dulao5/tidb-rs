//! go-file: pkg/domain/domain_sysvars.go
//!
//! Domain-level system variable callbacks (`pkg/domain/domain_sysvars.go`).
//!
//! [`Domain::init_domain_sys_vars`] registers all read-only-safe domain sysvar hooks:
//! `SetStatsCacheCapacity`, `SetPDClientDynamicOption`, `GetExternalTimestamp`,
//! `SetGlobalResourceControl`, `SetLowResolutionTSOUpdateInterval`, `ChangeSchemaCacheSize`,
//! and `ChangePDMetadataCircuitBreakerErrorRateThresholdRatio`.
//! `SetExternalTimestamp` writes PD and remains fenced (`X`) on the read-only node.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use futures::future::BoxFuture;
use tidb_base::Error;
use tidb_base::gofmt::Arg;
use tidb_kv::kv::Storage;
use tidb_sessionctx::variable::error::ErrWrongValueForVar;
use tidb_sessionctx::variable::varsutil::tidb_opt_on;
use tidb_sessionctx::variable::{
    TSOClientRPCModeDefault, TSOClientRPCModeParallel, TSOClientRPCModeParallelFast, hook_state,
    tidb_vars,
};

const TIDB_TSO_CLIENT_BATCH_MAX_WAIT_TIME: &str = "tidb_tso_client_batch_max_wait_time";
const TIDB_ENABLE_TSO_FOLLOWER_PROXY: &str = "tidb_enable_tso_follower_proxy";
const PD_ENABLE_FOLLOWER_HANDLE_REGION: &str = "pd_enable_follower_handle_region";
const TIDB_TSO_CLIENT_RPC_MODE: &str = "tidb_tso_client_rpc_mode";
const TIDB_ENABLE_BATCH_QUERY_REGION: &str = "tidb_enable_batch_query_region";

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
    *hook_state::GetExternalTimestamp.write() = Some(get_ext);
}

#[expect(
    clippy::disallowed_methods,
    reason = "sync-over-async bridge for a synchronous hook; blocks a session thread only for rare @@global.tidb_external_ts reads (cost documented above)"
)]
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

/// Applies `tidb_cb_pd_metadata_error_rate_threshold_ratio` (percentage `0..=100`) to the
/// PD metadata circuit breaker configuration (`pkg/domain/domain_sysvars.go:165-169`).
///
/// `client-rust` does not expose Go client-go's mutable PD metadata circuit-breaker settings
/// object; this records the update cleanly without issuing any write RPC.
// go: changePDMetadataCircuitBreakerErrorRateThresholdRatio L2 (client-rust has no mutable circuit-breaker settings object; records debug no-op without write RPC)
pub fn change_pd_metadata_circuit_breaker_error_rate_threshold_ratio(error_rate_ratio: u32) {
    tidb_base::log_debug!(
        "update PD metadata circuit breaker error rate threshold ratio",
        "errorRateThresholdPct" => error_rate_ratio,
    );
}

// glue: shared local implementation of Domain.setPDClientDynamicOption for hook callbacks
fn apply_pd_client_dynamic_option<F>(name: &str, s_val: &str, mut update: F) -> Result<(), Error>
where
    F: FnMut(&str, &str) -> Result<(), Error>,
{
    match name {
        TIDB_TSO_CLIENT_BATCH_MAX_WAIT_TIME => {
            let val: f64 = s_val
                .parse()
                .map_err(|e: std::num::ParseFloatError| tidb_base::errors::new(e.to_string()))?;
            update("MaxTSOBatchWaitInterval", s_val)?;
            tidb_vars::MaxTSOBatchWaitInterval.store(val);
        }
        TIDB_ENABLE_TSO_FOLLOWER_PROXY => {
            let val = tidb_opt_on(s_val);
            update("EnableTSOFollowerProxy", s_val)?;
            tidb_vars::EnableTSOFollowerProxy.store(val, Ordering::SeqCst);
        }
        PD_ENABLE_FOLLOWER_HANDLE_REGION => {
            let val = tidb_opt_on(s_val);
            update("EnableFollowerHandle", s_val)?;
            tidb_vars::EnablePDFollowerHandleRegion.store(val, Ordering::SeqCst);
        }
        TIDB_TSO_CLIENT_RPC_MODE => {
            let concurrency = if s_val == TSOClientRPCModeDefault {
                "1"
            } else if s_val == TSOClientRPCModeParallel {
                "2"
            } else if s_val == TSOClientRPCModeParallelFast {
                "4"
            } else {
                return Err(ErrWrongValueForVar.gen_with_stack_by_args(vec![
                    Arg::from(name.to_owned()),
                    Arg::from(s_val.to_owned()),
                ]));
            };
            update("TSOClientRPCConcurrency", concurrency)?;
        }
        TIDB_ENABLE_BATCH_QUERY_REGION => {
            let val = tidb_opt_on(s_val);
            update("EnableRouterClient", s_val)?;
            tidb_vars::EnableBatchQueryRegion.store(val, Ordering::SeqCst);
        }
        _ => {}
    }
    Ok(())
}

// glue: shared local implementation of Domain.setGlobalResourceControl
fn apply_global_resource_control(
    enable: bool,
    controller_slot: Option<
        &parking_lot::RwLock<Option<Arc<tikv_client::ResourceGroupController>>>,
    >,
) {
    tidb_vars::EnableResourceControl.store(enable, Ordering::SeqCst);
    if let Some(slot) = controller_slot
        && let Some(ctl) = slot.read().as_ref()
    {
        ctl.set_enabled(enable);
    }
}

#[cfg(test)]
static DOMAIN_SYSVAR_HOOK_LOCK: parking_lot::ReentrantMutex<()> =
    parking_lot::ReentrantMutex::new(());

impl Domain {
    /// Initializes domain-bound global system variable callbacks (`pkg/domain/domain_sysvars.go:34-52`).
    ///
    /// Uses `Weak` references to domain internals (`store`, `info_cache`, `stats_handle`) so
    /// closing and dropping the domain releases handles cleanly without reference cycles.
    // go: Domain.initDomainSysVars L2 (registers all read-only-safe domain sysvar hooks; SetExternalTimestamp stays fenced as X on the read-only node)
    pub fn init_domain_sys_vars(&self) {
        #[cfg(test)]
        let _hook_guard = DOMAIN_SYSVAR_HOOK_LOCK.lock();
        let store = self.store();
        if store.get_oracle().is_some() {
            let ctrl_slot = Arc::clone(&self.ctrl_handle);
            register_get_external_timestamp(Arc::downgrade(&store), move || {
                ctrl_slot.read().clone()
            });
        }

        let weak_store = Arc::downgrade(&store);
        *hook_state::SetLowResolutionTSOUpdateInterval.write() =
            Some(Arc::new(move |interval: Duration| {
                let Some(store) = weak_store.upgrade() else {
                    return Ok(());
                };
                set_low_resolution_tso_update_interval_on_store(&*store, interval)
            }));

        let weak_stats = Arc::downgrade(&self.stats_handle);
        *hook_state::SetStatsCacheCapacity.write() = Some(Arc::new(move |cap: i64| {
            let Some(slot) = weak_stats.upgrade() else {
                return;
            };
            if let Some(stats_handle) = slot.read().as_ref() {
                stats_handle.stats_cache().set_stats_cache_capacity(cap);
            }
        }));
        // Reconcile an already-attached stats handle with `StatsCacheMemQuota` in case
        // `SysVarSync` applied a persisted `tidb_stats_cache_mem_quota` before this hook ran.
        if let Some(stats_handle) = self.stats_handle() {
            let current_quota = tidb_vars::StatsCacheMemQuota.load(Ordering::SeqCst);
            stats_handle
                .stats_cache()
                .set_stats_cache_capacity(current_quota);
        }

        let weak_store_pd = Arc::downgrade(&store);
        *hook_state::SetPDClientDynamicOption.write() =
            Some(Arc::new(move |name: &str, s_val: &str| {
                let _store = weak_store_pd.upgrade();
                apply_pd_client_dynamic_option(name, s_val, |opt, val| {
                    tidb_base::log_debug!(
                        "pd client dynamic option updated on read-only node",
                        "option" => opt,
                        "value" => val,
                    );
                    Ok(())
                })
            }));

        let weak_rc = Arc::downgrade(&self.resource_groups_controller);
        *hook_state::SetGlobalResourceControl.write() = Some(Arc::new(move |enable: bool| {
            let slot = weak_rc.upgrade();
            apply_global_resource_control(enable, slot.as_deref());
        }));

        let weak_info_cache = Arc::downgrade(&self.info_cache);
        *hook_state::ChangeSchemaCacheSize.write() = Some(Arc::new(move |size: u64| {
            let Some(info_cache) = weak_info_cache.upgrade() else {
                return Ok(());
            };
            // Read-only invariant (D06.5 spec §6 #4, §8.3 #1): update local InfoCache capacity
            // only; never write TiKV meta `SetSchemaCacheSize`.
            info_cache.data.set_cache_capacity(size);
            Ok(())
        }));
        // Reconcile the live InfoCache capacity with `SchemaCacheSize` in case `SysVarSync`
        // already applied a persisted `tidb_schema_cache_size` before this Domain registered
        // its hook.
        let current_schema_cache_size =
            tidb_sessionctx::variable::tidb_vars::SchemaCacheSize.load(Ordering::SeqCst);
        if self.info_cache.data.cache_capacity()
            != tidb_infoschema::infoschema_v2::schema_cache_capacity(current_schema_cache_size)
        {
            self.info_cache
                .data
                .set_cache_capacity(current_schema_cache_size);
        }

        let weak_info_cache_ver = Arc::downgrade(&self.info_cache);
        *hook_state::ResizeSchemaVersionCache.write() = Some(Arc::new(move |cap: usize| {
            let Some(info_cache) = weak_info_cache_ver.upgrade() else {
                return;
            };
            info_cache.re_size(cap);
        }));
        let current_ver_cache_cap = tidb_vars::SchemaVersionCacheLimit
            .load(Ordering::SeqCst)
            .max(0) as usize;
        if self.info_cache.capacity() != current_ver_cache_cap {
            self.info_cache.re_size(current_ver_cache_cap);
        }

        *hook_state::ChangePDMetadataCircuitBreakerErrorRateThresholdRatio.write() = Some(
            Arc::new(change_pd_metadata_circuit_breaker_error_rate_threshold_ratio),
        );
    }

    /// Sets the statistics cache memory capacity (`pkg/domain/domain_sysvars.go:55-61`).
    // go: Domain.setStatsCacheCapacity L1
    pub fn set_stats_cache_capacity(&self, c: i64) {
        let Some(stats_handle) = self.stats_handle() else {
            return;
        };
        stats_handle.stats_cache().set_stats_cache_capacity(c);
    }

    /// Updates PD client dynamic read options and their global sysvar atomics
    /// (`pkg/domain/domain_sysvars.go:63-118`).
    // go: Domain.setPDClientDynamicOption L2 (forwards via Domain::update_pd_client; client-rust dynamic options not exposed as mutable PD client RPCs are logged as no-op)
    pub fn set_pd_client_dynamic_option(&self, name: &str, s_val: &str) -> Result<(), Error> {
        apply_pd_client_dynamic_option(name, s_val, |opt, val| self.update_pd_client(opt, val))
    }

    /// Updates the read-only node's global resource-control switch atomic and syncs the
    /// PD-backed `ResourceGroupController` without writing PD/TiKV
    /// (`pkg/domain/domain_sysvars.go:120-126`).
    // go: Domain.setGlobalResourceControl L1
    pub fn set_global_resource_control(&self, enable: bool) {
        apply_global_resource_control(enable, Some(&self.resource_groups_controller));
    }

    /// Updates `tidb_low_resolution_tso_update_interval` on this domain's store oracle
    /// (`pkg/domain/domain_sysvars.go:128-130`).
    // go: Domain.setLowResolutionTSOUpdateInterval L1
    pub fn set_low_resolution_tso_update_interval(&self, interval: Duration) -> Result<(), Error> {
        let store = self.store();
        set_low_resolution_tso_update_interval_on_store(&*store, interval)
    }

    /// Applies a dynamic option to the underlying PD client (`pkg/domain/domain_sysvars.go:133-143`).
    ///
    /// On the read-only node, `client-rust` does not expose a mutable `UpdateOption` endpoint on
    /// `PdClient`; this logs the requested option at `DEBUG` level and succeeds without issuing
    /// any write RPC.
    // go: Domain.updatePDClient L2 (client-rust has no mutable pd.Client.UpdateOption; logs debug no-op without write RPC)
    pub fn update_pd_client(&self, option: &str, val: &str) -> Result<(), Error> {
        if self.store().diag_storage().is_none() {
            return Ok(());
        }
        tidb_base::log_debug!(
            "pd client dynamic option updated on read-only node",
            "option" => option,
            "value" => val,
        );
        Ok(())
    }

    /// Reads the cluster's external timestamp from PD (`@@global.tidb_external_ts`,
    /// `pkg/domain/domain_sysvars.go:149-151`).
    // go: Domain.getExternalTimestamp L1
    pub fn get_external_timestamp(&self) -> Result<u64, Error> {
        let ctrl = self.ctrl_handle.read().clone();
        get_external_timestamp_on_store(&*self.store(), ctrl)
    }

    /// Updates the local `InfoCache` capacity (`tidb_schema_cache_size`,
    /// `pkg/domain/domain_sysvars.go:153-163`).
    ///
    /// Read-only invariant (`D06.5` spec §6 #4, §8.3 #1): **never** opens a TiKV write
    /// transaction to call `meta.Mutator.SetSchemaCacheSize`; updates only this node's
    /// `self.info_cache.data().set_cache_capacity(size)` (`0` preserves `R9` unbounded cache).
    // go: Domain.changeSchemaCacheSize L2 (read-only node updates local InfoCache capacity only and never writes TiKV meta SetSchemaCacheSize, spec §6 #4)
    pub fn change_schema_cache_size(&self, size: u64) -> Result<(), Error> {
        self.info_cache().data.set_cache_capacity(size);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use tidb_sessionctx::variable::{
        TSOClientRPCModeDefault, TSOClientRPCModeParallel, TSOClientRPCModeParallelFast,
        hook_state, tidb_vars,
    };

    use super::{
        PD_ENABLE_FOLLOWER_HANDLE_REGION, TIDB_ENABLE_BATCH_QUERY_REGION,
        TIDB_ENABLE_TSO_FOLLOWER_PROXY, TIDB_TSO_CLIENT_BATCH_MAX_WAIT_TIME,
        TIDB_TSO_CLIENT_RPC_MODE, change_pd_metadata_circuit_breaker_error_rate_threshold_ratio,
    };
    use crate::domain::tests::mock_test_domain;

    #[test]
    fn change_schema_cache_size_updates_local_cache_without_writing_tikv() {
        let dom = mock_test_domain();
        // mock_test_domain's storage panics in `begin()` — proving `change_schema_cache_size`
        // never opens a TiKV write transaction.
        dom.change_schema_cache_size(4096)
            .expect("local capacity update succeeds");
        assert_eq!(dom.info_cache().data.cache_capacity(), 4096);

        // Capacity 0 preserves R9 unbounded semantics (`u64::MAX`).
        dom.change_schema_cache_size(0)
            .expect("unbounded capacity update succeeds");
        assert_eq!(dom.info_cache().data.cache_capacity(), u64::MAX);

        // Verify the registered global hook targets this domain's InfoCache.
        let _hook_guard = super::DOMAIN_SYSVAR_HOOK_LOCK.lock();
        dom.init_domain_sys_vars();
        let hook = hook_state::ChangeSchemaCacheSize
            .read()
            .clone()
            .expect("ChangeSchemaCacheSize hook registered");
        hook(8192).expect("hook succeeds");
        assert_eq!(dom.info_cache().data.cache_capacity(), 8192);
    }

    #[test]
    fn schema_cache_size_sync_reconciles_startup_and_updates_domain_info_cache() {
        let _hook_guard = super::DOMAIN_SYSVAR_HOOK_LOCK.lock();
        type SchemaCacheHook =
            std::sync::Arc<dyn Fn(u64) -> Result<(), tidb_base::errors::Error> + Send + Sync>;
        struct Restore {
            prev_size: u64,
            prev_text: String,
            prev_hook: Option<SchemaCacheHook>,
        }
        impl Drop for Restore {
            fn drop(&mut self) {
                tidb_vars::SchemaCacheSize.store(self.prev_size, Ordering::SeqCst);
                tidb_vars::SchemaCacheSizeOriginText.store(self.prev_text.clone());
                *hook_state::ChangeSchemaCacheSize.write() = self.prev_hook.take();
            }
        }
        let _restore = Restore {
            prev_size: tidb_vars::SchemaCacheSize.load(Ordering::SeqCst),
            prev_text: tidb_vars::SchemaCacheSizeOriginText.load(),
            prev_hook: hook_state::ChangeSchemaCacheSize.read().clone(),
        };

        // 1. Persisted value loaded BEFORE Domain creation: `Domain::init_domain_sys_vars`
        //    must reconcile `info_cache.data` capacity immediately to 64 MiB.
        *hook_state::ChangeSchemaCacheSize.write() = None;
        tidb_sessionctx::variable::session::sync_readonly_memory_globals(|name| {
            (name == "tidb_schema_cache_size").then(|| "64MB".to_owned())
        });
        let dom = mock_test_domain();
        assert_eq!(
            dom.info_cache().data.cache_capacity(),
            64 << 20,
            "Domain startup must reconcile InfoCache capacity with pre-loaded SchemaCacheSize"
        );

        // 2. Runtime remote SET GLOBAL synced via `sync_readonly_memory_globals` updates both
        //    `SchemaCacheSize` and `dom.info_cache().data` without writing TiKV meta.
        tidb_sessionctx::variable::session::sync_readonly_memory_globals(|name| {
            (name == "tidb_schema_cache_size").then(|| "128MB".to_owned())
        });
        assert_eq!(dom.info_cache().data.cache_capacity(), 128 << 20);
        assert_eq!(tidb_vars::SchemaCacheSize.load(Ordering::SeqCst), 128 << 20);

        // 3. Shrinking back to 64MB updates InfoCache capacity and Prometheus limit gauge.
        tidb_metrics::registry::register_metrics();
        tidb_sessionctx::variable::session::sync_readonly_memory_globals(|name| {
            (name == "tidb_schema_cache_size").then(|| "64MB".to_owned())
        });
        assert_eq!(dom.info_cache().data.cache_capacity(), 64 << 20);
        let limit_val: f64 = tidb_metrics::gather_text()
            .lines()
            .find_map(|l| l.strip_prefix("tidb_domain_infoschema_v2_cache_limit "))
            .and_then(|v| v.trim().parse::<f64>().ok())
            .expect("tidb_domain_infoschema_v2_cache_limit gauge present");
        assert_eq!(
            limit_val,
            (64 << 20) as f64,
            "Prometheus cache_limit gauge must reflect 64 MiB after sync"
        );

        // 4. Value 0 maps to unbounded (`u64::MAX`) without writing TiKV meta, and the
        //    Prometheus limit gauge reports 0 (matching Go, not u64::MAX).
        tidb_sessionctx::variable::session::sync_readonly_memory_globals(|name| {
            (name == "tidb_schema_cache_size").then(|| "0".to_owned())
        });
        assert_eq!(dom.info_cache().data.cache_capacity(), u64::MAX);
        let limit_val_zero: f64 = tidb_metrics::gather_text()
            .lines()
            .find_map(|l| l.strip_prefix("tidb_domain_infoschema_v2_cache_limit "))
            .and_then(|v| v.trim().parse::<f64>().ok())
            .expect("tidb_domain_infoschema_v2_cache_limit gauge present");
        assert_eq!(
            limit_val_zero, 0.0,
            "Prometheus cache_limit gauge must report 0 (not u64::MAX) when cache is unbounded"
        );
    }

    #[test]
    fn sync_readonly_globals_updates_schema_version_cache_stats_quota_binding_timeout_and_alarms() {
        let _hook_guard = super::DOMAIN_SYSVAR_HOOK_LOCK.lock();
        type ResizeHook = std::sync::Arc<dyn Fn(usize) + Send + Sync>;
        type StatsCapHook = std::sync::Arc<dyn Fn(i64) + Send + Sync>;
        struct Restore {
            ver_limit: i64,
            stats_quota: i64,
            binding_timeout: u64,
            alarm_ratio: f64,
            alarm_keep: i64,
            resize_hook: Option<ResizeHook>,
            stats_hook: Option<StatsCapHook>,
        }
        impl Drop for Restore {
            fn drop(&mut self) {
                tidb_vars::SchemaVersionCacheLimit.store(self.ver_limit, Ordering::SeqCst);
                tidb_vars::StatsCacheMemQuota.store(self.stats_quota, Ordering::SeqCst);
                tidb_vars::LoadBindingTimeout.store(self.binding_timeout, Ordering::SeqCst);
                tidb_vars::MemoryUsageAlarmRatio.store(self.alarm_ratio);
                tidb_vars::MemoryUsageAlarmKeepRecordNum.store(self.alarm_keep, Ordering::SeqCst);
                *hook_state::ResizeSchemaVersionCache.write() = self.resize_hook.take();
                *hook_state::SetStatsCacheCapacity.write() = self.stats_hook.take();
            }
        }
        let _restore = Restore {
            ver_limit: tidb_vars::SchemaVersionCacheLimit.load(Ordering::SeqCst),
            stats_quota: tidb_vars::StatsCacheMemQuota.load(Ordering::SeqCst),
            binding_timeout: tidb_vars::LoadBindingTimeout.load(Ordering::SeqCst),
            alarm_ratio: tidb_vars::MemoryUsageAlarmRatio.load(),
            alarm_keep: tidb_vars::MemoryUsageAlarmKeepRecordNum.load(Ordering::SeqCst),
            resize_hook: hook_state::ResizeSchemaVersionCache.read().clone(),
            stats_hook: hook_state::SetStatsCacheCapacity.read().clone(),
        };

        // 1. Pre-Domain sync updates atomics without panicking when hooks are unregistered.
        *hook_state::ResizeSchemaVersionCache.write() = None;
        *hook_state::SetStatsCacheCapacity.write() = None;
        tidb_sessionctx::variable::session::sync_readonly_memory_globals(|name| match name {
            "tidb_schema_version_cache_limit" => Some("24".to_owned()),
            "tidb_stats_cache_mem_quota" => Some("67108864".to_owned()),
            "tidb_load_binding_timeout" => Some("450".to_owned()),
            "tidb_memory_usage_alarm_ratio" => Some("0.75".to_owned()),
            "tidb_memory_usage_alarm_keep_record_num" => Some("12".to_owned()),
            _ => None,
        });
        assert_eq!(
            tidb_vars::SchemaVersionCacheLimit.load(Ordering::SeqCst),
            24
        );
        assert_eq!(
            tidb_vars::StatsCacheMemQuota.load(Ordering::SeqCst),
            67_108_864
        );
        assert_eq!(tidb_vars::LoadBindingTimeout.load(Ordering::SeqCst), 450);
        assert!((tidb_vars::MemoryUsageAlarmRatio.load() - 0.75).abs() < 1e-9);
        assert_eq!(
            tidb_vars::MemoryUsageAlarmKeepRecordNum.load(Ordering::SeqCst),
            12
        );

        // 2. Domain creation reconciles InfoCache schema-version capacity and hooks runtime updates.
        let dom = mock_test_domain();
        assert_eq!(dom.info_cache().capacity(), 24);
        // Unchanged capacity stays a no-op; shrinking trims capacity dynamically.
        tidb_sessionctx::variable::session::sync_readonly_memory_globals(|name| match name {
            "tidb_schema_version_cache_limit" => Some("24".to_owned()),
            _ => None,
        });
        assert_eq!(dom.info_cache().capacity(), 24);
        tidb_sessionctx::variable::session::sync_readonly_memory_globals(|name| match name {
            "tidb_schema_version_cache_limit" => Some("8".to_owned()),
            _ => None,
        });
        assert_eq!(dom.info_cache().capacity(), 8);

        // 3. Stats cache capacity callback fires on runtime quota change and reconciles on attach.
        let seen_quota = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(-1));
        let seen_quota_cb = std::sync::Arc::clone(&seen_quota);
        *hook_state::SetStatsCacheCapacity.write() = Some(std::sync::Arc::new(move |cap| {
            seen_quota_cb.store(cap, Ordering::SeqCst);
        }));
        tidb_sessionctx::variable::session::sync_readonly_memory_globals(|name| match name {
            "tidb_stats_cache_mem_quota" => Some("134217728".to_owned()),
            _ => None,
        });
        assert_eq!(seen_quota.load(Ordering::SeqCst), 134_217_728);
        assert_eq!(
            tidb_vars::StatsCacheMemQuota.load(Ordering::SeqCst),
            134_217_728
        );
    }

    #[tokio::test]
    async fn shrinking_schema_cache_size_via_domain_hook_evicts_resident_tables() {
        use std::sync::Arc;
        use tidb_infoschema::new_builder;
        use tidb_model::{ColumnInfo, DBInfo, StatePublic, TableInfo};
        use tidb_parser::model::CIStr;

        let _hook_guard = super::DOMAIN_SYSVAR_HOOK_LOCK.lock();
        type SchemaCacheHook =
            std::sync::Arc<dyn Fn(u64) -> Result<(), tidb_base::errors::Error> + Send + Sync>;
        struct Restore {
            prev_size: u64,
            prev_text: String,
            prev_hook: Option<SchemaCacheHook>,
        }
        impl Drop for Restore {
            fn drop(&mut self) {
                tidb_vars::SchemaCacheSize.store(self.prev_size, Ordering::SeqCst);
                tidb_vars::SchemaCacheSizeOriginText.store(self.prev_text.clone());
                *hook_state::ChangeSchemaCacheSize.write() = self.prev_hook.take();
            }
        }
        let _restore = Restore {
            prev_size: tidb_vars::SchemaCacheSize.load(Ordering::SeqCst),
            prev_text: tidb_vars::SchemaCacheSizeOriginText.load(),
            prev_hook: hook_state::ChangeSchemaCacheSize.read().clone(),
        };

        tidb_metrics::registry::register_metrics();
        let read_evict_counter = || -> f64 {
            tidb_metrics::gather_text()
                .lines()
                .find_map(|l| l.strip_prefix("tidb_domain_infoschema_v2_cache{type=\"evict\"} "))
                .and_then(|v| v.trim().parse::<f64>().ok())
                .unwrap_or(0.0)
        };

        let dom = mock_test_domain();
        let data = Arc::clone(&dom.info_cache().data);
        data.set_cache_capacity(512 << 20);

        let mut tables = Vec::new();
        for i in 1..=8_i64 {
            let tbl = Arc::new(TableInfo {
                id: 1000 + i,
                name: CIStr::new(&format!("t_{i}")),
                columns: Some(vec![Arc::new(ColumnInfo {
                    id: 1,
                    name: CIStr::new("id"),
                    state: StatePublic,
                    ..Default::default()
                })]),
                state: StatePublic,
                ..Default::default()
            });
            tables.push(tbl);
        }
        let mut db = DBInfo {
            id: 100,
            name: CIStr::new("evict_db"),
            state: StatePublic,
            ..Default::default()
        };
        db.deprecated.tables = Some(tables);

        let mut b = new_builder(None, None, Arc::clone(&data));
        b.init_with_db_infos(vec![db], Vec::new(), Vec::new(), 1)
            .await
            .expect("init_with_db_infos");
        let _is = b.build(1).await;

        let initial_len = data.cache_len();
        let initial_size = data.cache_size();
        assert!(initial_len >= 8);
        assert!(initial_size > 0);
        let half_cap = initial_size / 2;
        let evict_before = read_evict_counter();

        // Invoke the registered ChangeSchemaCacheSize hook (same hook called by SysVarSync /
        // SetGlobal) to shrink capacity to half the current resident size.
        let hook = hook_state::ChangeSchemaCacheSize
            .read()
            .clone()
            .expect("ChangeSchemaCacheSize hook registered");
        hook(half_cap).expect("shrink succeeds");

        assert_eq!(data.cache_capacity(), half_cap);
        assert!(
            data.cache_size() <= half_cap,
            "cache_size ({}) must shrink to <= new capacity ({half_cap})",
            data.cache_size()
        );
        assert!(
            data.cache_len() < initial_len,
            "shrinking capacity must evict resident tables (before {initial_len}, after {})",
            data.cache_len()
        );
        let evict_after = read_evict_counter();
        assert!(
            evict_after > evict_before,
            "Prometheus evict counter must increase on shrink (before={evict_before}, after={evict_after})"
        );
    }

    #[test]
    fn set_stats_cache_capacity_and_global_resource_control_and_pd_options() {
        let dom = mock_test_domain();
        // Safe no-op when stats_handle is None.
        dom.set_stats_cache_capacity(1 << 20);

        // Global resource control atomic toggle.
        let prev_rc = tidb_vars::EnableResourceControl.load(Ordering::SeqCst);
        dom.set_global_resource_control(true);
        assert!(tidb_vars::EnableResourceControl.load(Ordering::SeqCst));
        dom.set_global_resource_control(false);
        assert!(!tidb_vars::EnableResourceControl.load(Ordering::SeqCst));
        tidb_vars::EnableResourceControl.store(prev_rc, Ordering::SeqCst);

        // PD dynamic options validation + atomic updates.
        let prev_wait = tidb_vars::MaxTSOBatchWaitInterval.load();
        dom.set_pd_client_dynamic_option(TIDB_TSO_CLIENT_BATCH_MAX_WAIT_TIME, "2.5")
            .unwrap();
        assert_eq!(tidb_vars::MaxTSOBatchWaitInterval.load(), 2.5);
        assert!(
            dom.set_pd_client_dynamic_option(TIDB_TSO_CLIENT_BATCH_MAX_WAIT_TIME, "not-a-float")
                .is_err()
        );
        tidb_vars::MaxTSOBatchWaitInterval.store(prev_wait);

        let prev_fp = tidb_vars::EnableTSOFollowerProxy.load(Ordering::SeqCst);
        dom.set_pd_client_dynamic_option(TIDB_ENABLE_TSO_FOLLOWER_PROXY, "ON")
            .unwrap();
        assert!(tidb_vars::EnableTSOFollowerProxy.load(Ordering::SeqCst));
        tidb_vars::EnableTSOFollowerProxy.store(prev_fp, Ordering::SeqCst);

        let prev_fh = tidb_vars::EnablePDFollowerHandleRegion.load(Ordering::SeqCst);
        dom.set_pd_client_dynamic_option(PD_ENABLE_FOLLOWER_HANDLE_REGION, "ON")
            .unwrap();
        assert!(tidb_vars::EnablePDFollowerHandleRegion.load(Ordering::SeqCst));
        tidb_vars::EnablePDFollowerHandleRegion.store(prev_fh, Ordering::SeqCst);

        let prev_bq = tidb_vars::EnableBatchQueryRegion.load(Ordering::SeqCst);
        dom.set_pd_client_dynamic_option(TIDB_ENABLE_BATCH_QUERY_REGION, "ON")
            .unwrap();
        assert!(tidb_vars::EnableBatchQueryRegion.load(Ordering::SeqCst));
        tidb_vars::EnableBatchQueryRegion.store(prev_bq, Ordering::SeqCst);

        for mode in [
            TSOClientRPCModeDefault,
            TSOClientRPCModeParallel,
            TSOClientRPCModeParallelFast,
        ] {
            dom.set_pd_client_dynamic_option(TIDB_TSO_CLIENT_RPC_MODE, mode)
                .unwrap();
        }
        assert!(
            dom.set_pd_client_dynamic_option(TIDB_TSO_CLIENT_RPC_MODE, "INVALID")
                .is_err()
        );

        change_pd_metadata_circuit_breaker_error_rate_threshold_ratio(25);
    }
}
