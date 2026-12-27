//! `Domain.closestReplicaReadCheckLoop` (`pkg/domain/domain.go:1621-1746`): decides whether this
//! node may use `tidb_replica_read = 'closest-adaptive'`.
//!
//! Every node of the cluster, Go or Rust, runs the same check over the same data (the server
//! infos in etcd and the stores in PD), so the nodes agree on which of them read from their own
//! zone.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use tidb_base::Error;
use tidb_kv::diag::DiagStoreMeta;
use tidb_sessionctx::variable::session_methods::set_enable_adaptive_replica_read;

use crate::domain::Domain;
use crate::infosync::ServerInfo;
use crate::syncer::wait_watch_true;

/// `placement.DCLabelKey`.
const DC_LABEL_KEY: &str = "zone";
/// `metapb.NodeState_Removing`; `NodeState_Removed` is the only state after it.
const NODE_STATE_REMOVING: i32 = 2;
/// The ticker of `closestReplicaReadCheckLoop`.
const CHECK_INTERVAL: Duration = Duration::from_secs(60);

// go: engine.IsTiFlash L1
fn is_tiflash(store: &DiagStoreMeta) -> bool {
    store
        .labels
        .iter()
        .any(|l| l.key == "engine" && (l.value == "tiflash" || l.value == "tiflash_compute"))
}

/// The zones with a TiKV store.
// go-part: Domain.checkReplicaRead
fn zones_with_stores(stores: &[DiagStoreMeta]) -> HashSet<&str> {
    stores
        .iter()
        // skip removed stores and tiflash
        .filter(|s| s.node_state < NODE_STATE_REMOVING && !is_tiflash(s))
        .filter_map(|s| {
            s.labels
                .iter()
                .find(|l| l.key == DC_LABEL_KEY && !l.value.is_empty())
        })
        .map(|l| l.value.as_str())
        .collect()
}

/// Whether the server `id` in `zone` may read from its own zone. The answer is no when the zone
/// has more servers than another zone with stores, and `id` is one of the surplus servers with
/// the biggest IDs. This keeps the read traffic of the zones even.
// go-part: Domain.checkReplicaRead
fn closest_read_allowed<'a>(
    id: &str,
    zone: &str,
    store_zones: &HashSet<&str>,
    servers: impl IntoIterator<Item = (&'a str, Option<&'a str>)>,
) -> bool {
    let mut servers_of_zone: HashMap<&str, usize> = store_zones.iter().map(|z| (*z, 0)).collect();
    let mut ids_in_this_zone = Vec::new();
    for (server_id, server_zone) in servers {
        let Some(server_zone) = server_zone else {
            continue;
        };
        if let Some(count) = servers_of_zone.get_mut(server_zone) {
            *count += 1;
            if server_zone == zone {
                ids_in_this_zone.push(server_id);
            }
        }
    }
    let enabled_count = servers_of_zone.values().copied().min().unwrap_or(0);
    // Disable the servers with the bigger IDs: an ID never changes, so every server picks the
    // same ones.
    ids_in_this_zone.sort_unstable();
    !ids_in_this_zone
        .iter()
        .skip(enabled_count)
        .any(|s| *s == id)
}

fn zone_of(info: &ServerInfo) -> Option<&str> {
    info.labels
        .get(DC_LABEL_KEY)
        .map(String::as_str)
        .filter(|z| !z.is_empty())
}

impl Domain {
    /// Starts `closestReplicaReadCheckLoop` if the store can list the stores of the cluster (Go:
    /// `pdCli != nil`).
    // go-part: Domain.Start
    pub(crate) fn start_closest_replica_read_check_loop(
        self: &Arc<Self>,
        handle: &tokio::runtime::Handle,
    ) {
        if self.info_syncer().is_none() || self.store().diag_storage().is_none() {
            return;
        }
        let mut slot = self.replica_read_check_handle.lock();
        if slot.is_none() {
            let domain = Arc::clone(self);
            *slot = Some(handle.spawn(async move {
                domain.closest_replica_read_check_loop().await;
            }));
        }
    }

    // go: Domain.closestReplicaReadCheckLoop L1
    async fn closest_replica_read_check_loop(&self) {
        let mut exit_rx = self.exit_tx.subscribe();
        // The first tick completes at once: "trigger check once instantly".
        let mut ticker = tokio::time::interval(CHECK_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let check = async {
                ticker.tick().await;
                self.check_replica_read().await
            };
            tokio::select! {
                biased;
                _ = wait_watch_true(&mut exit_rx) => break,
                res = check => {
                    if let Err(err) = res {
                        tidb_base::log_warn!("refresh replicaRead flag failed", "error" => &err);
                    }
                }
            }
        }
        tidb_base::log_info!("closestReplicaReadCheckLoop exited.");
    }

    /// Updates whether this node may use closest-adaptive reads. Does nothing unless the global
    /// `tidb_replica_read` is `closest-adaptive`.
    // go: Domain.checkReplicaRead L1
    async fn check_replica_read(&self) -> Result<(), Error> {
        let replica_read = self.get_global_var("tidb_replica_read").unwrap_or_default();
        if !replica_read.eq_ignore_ascii_case("closest-adaptive") {
            tidb_base::log_debug!(
                "closest replica read is not enabled, skip check!",
                "mode" => replica_read.as_str(),
            );
            return Ok(());
        }
        let store = self.store();
        let (Some(info), Some(pd)) = (self.info_syncer(), store.diag_storage()) else {
            return Ok(());
        };

        let local = info.get_local_server_info();
        let Some(zone) = zone_of(&local) else {
            let labels = format!("{:?}", local.labels);
            tidb_base::log_debug!(
                "server contains no 'zone' label, disable closest replica read",
                "labels" => labels.as_str(),
            );
            set_enable_adaptive_replica_read(false);
            return Ok(());
        };
        let stores = pd.get_all_stores(true).await?;
        let store_zones = zones_with_stores(&stores);
        // no stores in this AZ
        if !store_zones.contains(zone) {
            set_enable_adaptive_replica_read(false);
            return Ok(());
        }
        let servers = info.get_all_server_info().await?;
        let enabled = closest_read_allowed(
            &local.ddl_id,
            zone,
            &store_zones,
            servers.values().map(|s| (s.ddl_id.as_str(), zone_of(s))),
        );
        if set_enable_adaptive_replica_read(enabled) {
            tidb_base::log_info!(
                "tidb server adaptive closest replica read is changed",
                "enable" => enabled,
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use tidb_kv::diag::DiagStoreLabel;

    use super::*;

    fn store(labels: &[(&str, &str)]) -> DiagStoreMeta {
        DiagStoreMeta {
            labels: labels
                .iter()
                .map(|(k, v)| DiagStoreLabel {
                    key: (*k).to_owned(),
                    value: (*v).to_owned(),
                })
                .collect(),
            ..Default::default()
        }
    }

    /// The decision of `check_replica_read` for a node with a zone.
    fn allowed<const N: usize>(
        id: &str,
        zone: &str,
        stores: &[DiagStoreMeta],
        servers: [(&str, Option<&str>); N],
    ) -> bool {
        let zones = zones_with_stores(stores);
        zones.contains(zone) && closest_read_allowed(id, zone, &zones, servers)
    }

    fn stores() -> Vec<DiagStoreMeta> {
        ["zone1", "zone2", "zone3"]
            .map(|z| store(&[("zone", z)]))
            .to_vec()
    }

    /// The server lists and answers of Go's `TestClosestReplicaReadChecker`.
    // go-test: pkg/domain/domain_test.go TestClosestReplicaReadChecker
    #[test]
    fn closest_replica_read_checker() {
        let stores = stores();
        let two = [("s1", Some("zone1")), ("s2", Some("zone2"))];
        // A store in the zone, and as many servers as in the other zone.
        assert!(allowed("s2", "zone2", &stores[..2], two));
        // No store at all, no store in zone2, and zone3 without a server.
        for n in [0, 1, 3] {
            assert!(!allowed("s2", "zone2", &stores[..n], two), "{n} stores");
        }

        // zone2 has one server too many (the biggest ID loses), zone4 has no store.
        let five = [
            ("s22", Some("zone2")),
            ("s1", Some("zone1")),
            ("s2", Some("zone2")),
            ("s3", Some("zone3")),
            ("s4", Some("zone4")),
        ];
        for (id, zone, want) in [
            ("s1", "zone1", true),
            ("s2", "zone2", true),
            ("s22", "zone2", false),
            ("s3", "zone3", true),
            ("s4", "zone4", false),
        ] {
            assert_eq!(allowed(id, zone, &stores, five), want, "{id}");
        }
    }

    #[test]
    fn tiflash_and_removed_stores_do_not_count() {
        let one = [("s1", Some("zone1"))];
        let tiflash = store(&[("engine", "tiflash"), ("zone", "zone1")]);
        assert!(!allowed("s1", "zone1", std::slice::from_ref(&tiflash), one));
        let mut removing = store(&[("zone", "zone1")]);
        removing.node_state = NODE_STATE_REMOVING;
        assert!(!allowed(
            "s1",
            "zone1",
            std::slice::from_ref(&removing),
            one
        ));

        // In another zone they must not lower the number of allowed servers to zero either.
        let mut others = vec![store(&[("zone", "zone1")]), tiflash, removing];
        others[1].labels[1].value = "zone2".to_owned();
        others[2].labels[0].value = "zone3".to_owned();
        assert!(allowed("s1", "zone1", &others, one));
    }
}
