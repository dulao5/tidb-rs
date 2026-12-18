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
