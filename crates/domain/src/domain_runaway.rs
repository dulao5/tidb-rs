//! go-file: pkg/domain/runaway.go
//!
//! Initializes the PD-backed [`tikv_client::ResourceGroupController`] and read-only
//! [`crate::runaway::Manager`] for [`Domain`] (block D15.2, owner decisions D1-A & D2-A).

use std::sync::Arc;
use std::sync::atomic::Ordering;

use tidb_base::Error;
use tidb_sessionctx::variable::tidb_vars;

use crate::domain::Domain;
use crate::runaway;

/// Formats `ip` and `port` like Go `net.JoinHostPort`.
// glue: Go net.JoinHostPort equivalent for server_addr
#[cfg(feature = "etcd")]
pub(crate) fn join_host_port(ip: &str, port: u32) -> String {
    if ip.contains(':') {
        format!("[{ip}]:{port}")
    } else {
        format!("{ip}:{port}")
    }
}

impl Domain {
    /// Initializes the PD-backed [`tikv_client::ResourceGroupController`] and installs both the
    /// controller and a read-only [`runaway::Manager`] on this [`Domain`]
    /// (`pkg/domain/runaway.go:30-52`).
    ///
    /// For non-TiKV stores (unit tests / mock storage), logs a warning and returns `Ok(())`
    /// without failing startup, matching Go's `pdClient == nil` path.
    ///
    /// Under owner decision D1-A, the `RunawayManager` reads `mysql.tidb_runaway_watch` /
    /// `mysql.tidb_runaway_watch_done` via direct KV snapshot scans and never writes system
    /// tables. The `ResourceGroupController` provides RU accounting (with live PD RU
    /// coefficients), metadata caching/watching, priority override (`OverridePriority`), and the
    /// limit of a group: a request waits for the tokens that PD gives the group.
    ///
    /// Call it when the server ID is known: PD divides the tokens of a group among the servers.
    // go: Domain.initResourceGroupsController L2 (uses client-rust ResourceGroupController, and a read-only runaway::Manager as decided in D1-A)
    pub async fn init_resource_groups_controller(&self, server_addr: String) -> Result<(), Error> {
        let Some(tikv_store) = self
            .store()
            .into_any_arc()
            .and_then(|a| a.downcast::<tidb_store::driver::TikvStore>().ok())
        else {
            tidb_base::log_warn!("cannot setup up resource controller, not using tikv storage");
            return Ok(());
        };

        let control = tikv_store
            .client()
            .init_resource_group_controller()
            .await
            .map_err(|e| tidb_base::errors::new(format!("init resource group controller: {e}")))?;

        control.set_client_unique_id(self.server_id());
        let enabled = tidb_vars::EnableResourceControl.load(Ordering::SeqCst);
        control.set_enabled(enabled);

        let rm = runaway::new_runaway_manager(
            Some(Arc::clone(&control)),
            server_addr,
            self.store(),
            self.info_cache_arc(),
            self.meta_read_policy(),
            self.runaway_cancel.clone(),
        );
        self.set_resource_groups_controller(Some(control));
        self.set_runaway_manager(Some(rm));
        Ok(())
    }
}
