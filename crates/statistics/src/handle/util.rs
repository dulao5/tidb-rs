//! go-file: pkg/statistics/handle/util/lease_getter.go
//! go-file: pkg/statistics/handle/util/table_info.go
//! go-file: pkg/statistics/handle/util/util.go
//!
//! Lease duration holder and table metadata lookup helpers for the statistics handle.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use tidb_infoschema::InfoSchemaV2;
use tidb_infoschema::infoschema_v2::{Ctx, TableItemOut, is_v2};
use tidb_infoschema::table::TableRef;

/// Converts a Go `time.Duration` to a TSO delta (`oracle.ComposeTS(d / 1ms, 0)`).
// go: pkg/statistics/handle/util/util.go DurationToTS L1
pub fn duration_to_ts(d: Duration) -> u64 {
    let ms = d.as_millis() as u64;
    ms << 18
}

/// LeaseGetter is used to get the stats lease.
pub trait LeaseGetter: Send + Sync {
    /// Lease returns the stats lease.
    // glue: Go interface method LeaseGetter.Lease
    fn lease(&self) -> Duration;
    /// SetLease sets the stats lease. Only used for test.
    // glue: Go interface method LeaseGetter.SetLease
    fn set_lease(&self, lease: Duration);
}

/// Atomic duration implementation of [`LeaseGetter`].
pub struct LeaseGetterImpl {
    lease_ns: AtomicI64, // N13-allow: Go atomic.Duration for stats lease, not shared stats metadata
}

/// NewLeaseGetter creates a new LeaseGetter.
// go: pkg/statistics/handle/util/lease_getter.go NewLeaseGetter L1
pub fn new_lease_getter(lease: Duration) -> Arc<LeaseGetterImpl> {
    let ns = i64::try_from(lease.as_nanos()).unwrap_or(i64::MAX);
    Arc::new(LeaseGetterImpl {
        lease_ns: AtomicI64::new(ns), // N13-allow: atomic.Duration initialization
    })
}

impl LeaseGetter for LeaseGetterImpl {
    // go: pkg/statistics/handle/util/lease_getter.go leaseGetter.Lease L1
    fn lease(&self) -> Duration {
        let ns = self.lease_ns.load(Ordering::SeqCst);
        if ns <= 0 {
            Duration::ZERO
        } else {
            Duration::from_nanos(ns as u64)
        }
    }

    // go: pkg/statistics/handle/util/lease_getter.go leaseGetter.SetLease L1
    fn set_lease(&self, lease: Duration) {
        let ns = i64::try_from(lease.as_nanos()).unwrap_or(i64::MAX);
        self.lease_ns.store(ns, Ordering::SeqCst);
    }
}

struct InitStatsPidCache {
    pid2tid: HashMap<i64, i64>,
    schema_version: i64,
}

/// TableInfoGetter is used to get table meta info.
pub struct TableInfoGetterImpl {
    for_init_stats_v1_only: RwLock<InitStatsPidCache>, // N13-allow: V1 partition-ID cache, not shared stats metadata
}

/// NewTableInfoGetter creates a TableInfoGetter.
// go: pkg/statistics/handle/util/table_info.go NewTableInfoGetter L1
pub fn new_table_info_getter() -> TableInfoGetterImpl {
    let cache = InitStatsPidCache {
        pid2tid: HashMap::new(),
        schema_version: 0,
    };
    TableInfoGetterImpl {
        for_init_stats_v1_only: RwLock::new(cache), // N13-allow: V1 partition-ID cache constructor
    }
}

impl Default for TableInfoGetterImpl {
    // glue: Default impl for TableInfoGetterImpl
    fn default() -> Self {
        new_table_info_getter()
    }
}

impl TableInfoGetterImpl {
    /// TableInfoByID returns the table info specified by the physicalID.
    /// If the physicalID corresponds to a partition, returns its parent table.
    // go: pkg/statistics/handle/util/table_info.go tableInfoGetterImpl.TableInfoByID L1
    pub async fn table_info_by_id(&self, is: &InfoSchemaV2, physical_id: i64) -> Option<TableRef> {
        match is.table_by_id_checked(Ctx::background(), physical_id).await {
            Ok(Some(tbl)) => return Some(tbl),
            Ok(None) => {}
            Err(err) => {
                tidb_base::log_warn!(
                    "skipping incompatible table in stats TableInfoByID",
                    "physicalID" => physical_id,
                    "error" => &err,
                );
                return None;
            }
        }
        match is.find_table_by_partition_id_checked(physical_id).await {
            Ok((tbl, _, _)) => tbl,
            Err(err) => {
                tidb_base::log_warn!(
                    "skipping incompatible partitioned table in stats TableInfoByID",
                    "physicalID" => physical_id,
                    "error" => &err,
                );
                None
            }
        }
    }

    /// TableInfoByIDForInitStats returns the table info specified by the physicalID for
    /// initializing stats.
    // go: pkg/statistics/handle/util/table_info.go tableInfoGetterImpl.TableInfoByIDForInitStats L1
    pub async fn table_info_by_id_for_init_stats(
        &self,
        is: &InfoSchemaV2,
        physical_id: i64,
    ) -> Option<TableRef> {
        let (v2, _) = is_v2(is);
        if v2 {
            return self.table_info_by_id(is, physical_id).await;
        }
        let mapped_id = {
            let mut cache = self
                .for_init_stats_v1_only
                .write()
                .expect("for_init_stats_v1_only poisoned");
            if is.schema_meta_version() != cache.schema_version {
                cache.schema_version = is.schema_meta_version();
                cache.pid2tid = build_partition_id_2_table_id(is);
            }
            cache.pid2tid.get(&physical_id).copied()
        };
        let target_id = mapped_id.unwrap_or(physical_id);
        match is.table_by_id_checked(Ctx::background(), target_id).await {
            Ok(tbl) => tbl,
            Err(err) => {
                tidb_base::log_warn!(
                    "skipping incompatible table in stats TableInfoByIDForInitStats",
                    "tableID" => target_id,
                    "error" => &err,
                );
                None
            }
        }
    }

    /// TableItemByID returns the lightweight table meta specified by the physicalID.
    /// This is a pure memory operation.
    // go: pkg/statistics/handle/util/table_info.go tableInfoGetterImpl.TableItemByID L1
    pub fn table_item_by_id(&self, is: &InfoSchemaV2, id: i64) -> Option<TableItemOut> {
        if let Some(item) = is.table_item_by_id(id) {
            return Some(item);
        }
        is.table_item_by_partition_id(id)
    }
}

/// buildPartitionID2TableID builds the map from partition ID to table ID.
// go: pkg/statistics/handle/util/table_info.go buildPartitionID2TableID L1
pub fn build_partition_id_2_table_id(is: &InfoSchemaV2) -> HashMap<i64, i64> {
    let mut mapper = HashMap::new();
    let rs = is.list_tables_with_special_attribute(tidb_infoschema::context::partition_attribute);
    for db in rs {
        for tbl in db.table_infos {
            if let Some(pi) = tbl.get_partition_info() {
                for def in pi.definitions.as_deref().unwrap_or(&[]) {
                    mapper.insert(def.id, tbl.id);
                }
            }
        }
    }
    mapper
}
