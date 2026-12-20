//! go-file: pkg/store/driver/txn/snapshot.go
//!
//! `tikvSnapshot`: TiDB's `kv.Snapshot` over client-go's `txnsnapshot.KVSnapshot` (here the
//! client-rust boundary [`KVSnapshot`]) with streaming [`TikvScanner`] (`Iter` /
//! `IterReverse`) and non-recursive [`SnapshotInterceptor`] dispatch.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tidb_kv::kv::{
    BatchGetOption, BatchGetter, GetOption, Getter, IsoLevel, Iterator, KvFuture, OptionValue,
    Retriever, Snapshot, SnapshotInterceptor, ValueEntry,
};
use tidb_kv::option::ReplicaReadType;
use tidb_kv::{Context, Key};
use tikv_client::proto::metapb;

use super::error::extract_key_err;
use super::scanner::TikvScanner;
use crate::driver::error::to_tidb_err;
use crate::driver::tikv::{self, KVSnapshot};

/// Non-intercepting view of [`KVSnapshot`] passed to [`SnapshotInterceptor`] callbacks
/// (Go passes `NewSnapshot(s.KVSnapshot)` without `interceptor`), so interceptor callbacks
/// cannot recurse into themselves and can borrow `&'a dyn Snapshot` for the returned iterator's
/// lifetime `'a`.
// glue: non-intercepting snapshot view for SnapshotInterceptor callbacks
struct RawTikvSnapshot {
    kv_snapshot: Arc<KVSnapshot>,
}

/// tikvSnapshot implements kv.Snapshot.
pub struct TikvSnapshot {
    raw: RawTikvSnapshot,
    /// `interceptor` (set by `SetOption(kv.SnapInterceptor, ...)`, so behind a lock: Go's
    /// `SetOption` takes a pointer receiver, the Rust trait `&self`).
    interceptor: parking_lot::RwLock<Option<Arc<dyn SnapshotInterceptor>>>,
}

/// NewSnapshot creates a kv.Snapshot with txnsnapshot.KVSnapshot.
// go: NewSnapshot L1
pub fn new_snapshot(snapshot: Arc<KVSnapshot>) -> TikvSnapshot {
    TikvSnapshot {
        raw: RawTikvSnapshot {
            kv_snapshot: snapshot,
        },
        interceptor: parking_lot::RwLock::new(None),
    }
}

impl TikvSnapshot {
    /// The client-go snapshot (Go's embedded `*txnsnapshot.KVSnapshot`).
    // glue: accessor of the embedded KVSnapshot
    pub fn kv_snapshot(&self) -> &Arc<KVSnapshot> {
        &self.raw.kv_snapshot
    }

    // glue: reads the interceptor field
    fn interceptor(&self) -> Option<Arc<dyn SnapshotInterceptor>> {
        self.interceptor.read().clone()
    }
}

impl BatchGetter for RawTikvSnapshot {
    // glue: forwards non-intercepted BatchGet to KVSnapshot
    fn batch_get<'a>(
        &'a self,
        ctx: &'a Context,
        keys: &'a [Key],
        options: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        Box::pin(async move {
            let data = self
                .kv_snapshot
                .batch_get(ctx, &to_tikv_keys(keys), options)
                .await;
            data.map_err(extract_key_err)
        })
    }
}

impl Getter for RawTikvSnapshot {
    // glue: forwards non-intercepted Get to KVSnapshot
    fn get<'a>(
        &'a self,
        ctx: &'a Context,
        k: &'a Key,
        options: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        Box::pin(async move {
            let data = self.kv_snapshot.get(ctx, k, options).await;
            data.map_err(extract_key_err)
        })
    }
}

impl Retriever for RawTikvSnapshot {
    // glue: forwards non-intercepted Iter to KVSnapshot::scan_stream
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper_bound: &'f Key,
    ) -> KvFuture<'f, Box<dyn Iterator + 'a>> {
        Box::pin(async move {
            let scanner = self
                .kv_snapshot
                .scan_stream(k, upper_bound, false)
                .await
                .map_err(to_tidb_err)?;
            Ok(Box::new(TikvScanner::new(scanner)) as Box<dyn Iterator + 'a>)
        })
    }

    // glue: forwards non-intercepted IterReverse to KVSnapshot::scan_stream
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        lower_bound: &'f Key,
    ) -> KvFuture<'f, Box<dyn Iterator + 'a>> {
        Box::pin(async move {
            let scanner = self
                .kv_snapshot
                .scan_stream(lower_bound, k, true)
                .await
                .map_err(to_tidb_err)?;
            Ok(Box::new(TikvScanner::new(scanner)) as Box<dyn Iterator + 'a>)
        })
    }
}

impl Snapshot for RawTikvSnapshot {
    // glue: forwards Snapshot.SetOption on raw view without touching interceptor
    fn set_option(&self, opt: isize, val: OptionValue) {
        apply_kv_snapshot_option(&self.kv_snapshot, opt, &val);
    }
}

impl BatchGetter for TikvSnapshot {
    /// BatchGet gets all the keys' value from kv-server and returns a map contains key/value
    /// pairs. The map will not contain nonexistent keys.
    // go: tikvSnapshot.BatchGet L1 [M-BYTES]
    fn batch_get<'a>(
        &'a self,
        ctx: &'a Context,
        keys: &'a [Key],
        options: &'a [BatchGetOption],
    ) -> KvFuture<'a, HashMap<Vec<u8>, ValueEntry>> {
        Box::pin(async move {
            if let Some(interceptor) = self.interceptor() {
                return interceptor
                    .on_batch_get(ctx, &self.raw, keys, options)
                    .await;
            }
            self.raw.batch_get(ctx, keys, options).await
        })
    }
}

impl Getter for TikvSnapshot {
    /// Get gets the value for key k from snapshot.
    // go: tikvSnapshot.Get L1
    fn get<'a>(
        &'a self,
        ctx: &'a Context,
        k: &'a Key,
        options: &'a [GetOption],
    ) -> KvFuture<'a, ValueEntry> {
        Box::pin(async move {
            if let Some(interceptor) = self.interceptor() {
                return interceptor.on_get(ctx, &self.raw, k, options).await;
            }
            self.raw.get(ctx, k, options).await
        })
    }
}

impl Retriever for TikvSnapshot {
    /// Iter return a list of key-value pair after `k`.
    // go: tikvSnapshot.Iter L1
    fn iter<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        upper_bound: &'f Key,
    ) -> KvFuture<'f, Box<dyn Iterator + 'a>> {
        Box::pin(async move {
            if let Some(interceptor) = self.interceptor() {
                return interceptor.on_iter(&self.raw, k, upper_bound).await;
            }
            self.raw.iter(k, upper_bound).await
        })
    }

    /// IterReverse creates a reversed Iterator positioned on the first entry which key is less
    /// than k.
    // go: tikvSnapshot.IterReverse L1
    fn iter_reverse<'a: 'f, 'f>(
        &'a self,
        k: &'f Key,
        lower_bound: &'f Key,
    ) -> KvFuture<'f, Box<dyn Iterator + 'a>> {
        Box::pin(async move {
            if let Some(interceptor) = self.interceptor() {
                return interceptor.on_iter_reverse(&self.raw, k, lower_bound).await;
            }
            self.raw.iter_reverse(k, lower_bound).await
        })
    }
}

/// `val.(T)`: Go's type assertion, which panics on another type.
// glue: Go type assertion on SetOption's `any`
pub(crate) fn assert_type<T: Clone + 'static>(val: &OptionValue, opt: &str) -> T {
    match val.downcast_ref::<T>() {
        Some(v) => v.clone(),
        None => panic!(
            "interface conversion: interface {{}} is not {} (option {opt})",
            std::any::type_name::<T>()
        ),
    }
}

/// Extracts `kvopt::CollectRuntimeStats` (`Arc<SnapshotRuntimeStats>` or
/// `Option<Arc<SnapshotRuntimeStats>>`), panicking with the same message shape as [`assert_type`].
// glue: Go type assertion on SetOption(CollectRuntimeStats)'s `any`
pub(crate) fn extract_snapshot_runtime_stats(
    val: &OptionValue,
) -> Option<Arc<tidb_execdetails::clientgo::SnapshotRuntimeStats>> {
    if let Some(stats) = val.downcast_ref::<Arc<tidb_execdetails::clientgo::SnapshotRuntimeStats>>()
    {
        Some(Arc::clone(stats))
    } else if let Some(stats) =
        val.downcast_ref::<Option<Arc<tidb_execdetails::clientgo::SnapshotRuntimeStats>>>()
    {
        stats.clone()
    } else {
        panic!(
            "interface conversion: interface {{}} is not {} or {} (option CollectRuntimeStats)",
            std::any::type_name::<Arc<tidb_execdetails::clientgo::SnapshotRuntimeStats>>(),
            std::any::type_name::<Option<Arc<tidb_execdetails::clientgo::SnapshotRuntimeStats>>>(),
        );
    }
}

// glue: shared Snapshot::set_option dispatcher for TikvSnapshot and RawTikvSnapshot
fn apply_kv_snapshot_option(kv_snapshot: &KVSnapshot, opt: isize, val: &OptionValue) {
    use tidb_kv::option as o;
    match opt {
        o::IsolationLevel => {
            let level = get_tikv_isolation_level(assert_type::<IsoLevel>(val, "IsolationLevel"));
            kv_snapshot.set_isolation_level(level);
        }
        o::Priority => {
            kv_snapshot.set_priority(get_tikv_priority(assert_type::<isize>(val, "Priority")));
        }
        o::NotFillCache => {
            kv_snapshot.set_not_fill_cache(assert_type::<bool>(val, "NotFillCache"));
        }
        o::SnapshotTS => {
            kv_snapshot.set_snapshot_ts(assert_type::<u64>(val, "SnapshotTS"));
        }
        o::ReplicaRead => {
            let t = assert_type::<ReplicaReadType>(val, "ReplicaRead");
            kv_snapshot.set_replica_read(crate::driver::options::get_tikv_replica_read_type(t));
        }
        o::SampleStep => {
            kv_snapshot.set_sample_step(assert_type::<u32>(val, "SampleStep"));
        }
        o::TaskID => {
            kv_snapshot.set_task_id(assert_type::<u64>(val, "TaskID"));
        }
        o::CollectRuntimeStats => {
            kv_snapshot.set_runtime_stats(extract_snapshot_runtime_stats(val));
        }
        o::IsStalenessReadOnly => {
            kv_snapshot.set_is_staleness_read_only(assert_type::<bool>(val, "IsStalenessReadOnly"));
        }
        o::MatchStoreLabels => {
            kv_snapshot.set_match_store_labels(assert_type::<Vec<metapb::StoreLabel>>(
                val,
                "MatchStoreLabels",
            ));
        }
        o::ResourceGroupTag => {
            kv_snapshot.set_resource_group_tag(assert_type::<Vec<u8>>(val, "ResourceGroupTag"));
        }
        o::ResourceGroupTagger => {
            if let Some(tagger) = val.downcast_ref::<Arc<tidb_kv::copr::ResourceGroupTagBuilder>>()
            {
                kv_snapshot.set_resource_group_tagger(Some(Arc::clone(tagger)));
            } else if let Some(tagger) =
                val.downcast_ref::<Option<Arc<tidb_kv::copr::ResourceGroupTagBuilder>>>()
            {
                kv_snapshot.set_resource_group_tagger(tagger.clone());
            }
        }
        o::ReadReplicaScope => {
            kv_snapshot.set_read_replica_scope(assert_type::<String>(val, "ReadReplicaScope"));
        }
        o::RPCInterceptor => {
            if let Some(hook) = val.downcast_ref::<Arc<dyn tidb_kv::option::KvExecCounterHook>>() {
                kv_snapshot.set_rpc_interceptor(Some(Arc::clone(hook)));
            } else if let Some(hook) =
                val.downcast_ref::<Option<Arc<dyn tidb_kv::option::KvExecCounterHook>>>()
            {
                kv_snapshot.set_rpc_interceptor(hook.clone());
            } else {
                panic!(
                    "RPCInterceptor option expects Arc<dyn KvExecCounterHook> or Option<Arc<dyn KvExecCounterHook>>"
                );
            }
        }
        o::RequestSourceInternal => {
            kv_snapshot
                .set_request_source_internal(assert_type::<bool>(val, "RequestSourceInternal"));
        }
        o::RequestSourceType => {
            kv_snapshot.set_request_source_type(assert_type::<String>(val, "RequestSourceType"));
        }
        o::ExplicitRequestSourceType => {
            kv_snapshot.set_explicit_request_source_type(assert_type::<String>(
                val,
                "ExplicitRequestSourceType",
            ));
        }
        o::ReplicaReadAdjuster => {
            // TODO: wire `ReplicaReadAdjuster` into snapshot `ReplicaRead` /
            // `MatchStoreLabels` (mirroring Go `txnkv.ReplicaReadAdjuster` -> `KVSnapshot`);
            // the PointGet / BatchGet executors already pass the adjuster with the
            // row size (`GetAvgRowSize`) and route closest-adaptive reads to the leader until
            // then (client-go-parity §3.1.4 item 2).
        }
        o::ScanBatchSize => {
            let size = assert_type::<isize>(val, "ScanBatchSize");
            if size > 0 {
                kv_snapshot.set_scan_batch_size(size);
            }
        }
        o::ResourceGroupName => {
            kv_snapshot.set_resource_group_name(assert_type::<String>(val, "ResourceGroupName"));
        }
        o::LoadBasedReplicaReadThreshold => {
            kv_snapshot.set_load_based_replica_read_threshold(assert_type::<Duration>(
                val,
                "LoadBasedReplicaReadThreshold",
            ));
        }
        o::TiKVClientReadTimeout => {
            let ms = assert_type::<u64>(val, "TiKVClientReadTimeout");
            kv_snapshot.set_kv_read_timeout(Duration::from_millis(ms));
        }
        _ => {}
    }
}

impl Snapshot for TikvSnapshot {
    /// The option values are the Rust types of Go's: `kv.IsoLevel`, `isize` for Go's `int`,
    /// `bool`, `u64`, `kv.ReplicaReadType`, `u32`, `Arc<SnapshotRuntimeStats>` /
    /// `Option<Arc<SnapshotRuntimeStats>>` (`None` is Go's nil), `Vec<metapb::StoreLabel>`,
    /// `Vec<u8>`, `Arc<ResourceGroupTagBuilder>` / `Option<Arc<ResourceGroupTagBuilder>>`,
    /// `Arc<dyn KvExecCounterHook>` / `Option<Arc<dyn KvExecCounterHook>>`,
    /// `String`, `Arc<dyn SnapshotInterceptor>`, `Duration`. The snapshot `ReplicaReadAdjuster`
    /// (passed by the PointGet / BatchGet executors) is not wired into the client and is
    /// accepted without being applied.
    // go: tikvSnapshot.SetOption L1
    fn set_option(&self, opt: isize, val: OptionValue) {
        if opt == tidb_kv::option::SnapInterceptor {
            *self.interceptor.write() = Some(assert_type::<Arc<dyn SnapshotInterceptor>>(
                &val,
                "SnapInterceptor",
            ));
            return;
        }
        apply_kv_snapshot_option(&self.raw.kv_snapshot, opt, &val);
    }
}

/// `toTiKVKeys`: Go reinterprets `[]kv.Key` as `[][]byte`; here the keys are copied.
// go: toTiKVKeys L2 (copies the keys; Go reinterprets the slice with unsafe)
fn to_tikv_keys(keys: &[Key]) -> Vec<Vec<u8>> {
    keys.iter().map(|k| k.0.clone()).collect()
}

// go: getTiKVIsolationLevel L1
pub(crate) fn get_tikv_isolation_level(level: IsoLevel) -> tikv::IsoLevel {
    match level {
        tidb_kv::kv::SI => tikv::IsoLevel::SI,
        tidb_kv::kv::RC => tikv::IsoLevel::RC,
        tidb_kv::kv::RCCheckTS => tikv::IsoLevel::RCCheckTS,
        _ => tikv::IsoLevel::SI,
    }
}

// go: getTiKVPriority L1
pub(crate) fn get_tikv_priority(pri: isize) -> tikv::Priority {
    match pri {
        tidb_kv::kv::PriorityHigh => tikv::Priority::High,
        tidb_kv::kv::PriorityLow => tikv::Priority::Low,
        _ => tikv::Priority::Normal,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn isolation_level_and_priority() {
        assert_eq!(
            get_tikv_isolation_level(tidb_kv::kv::RC),
            tikv::IsoLevel::RC
        );
        assert_eq!(
            get_tikv_isolation_level(tidb_kv::kv::RCCheckTS),
            tikv::IsoLevel::RCCheckTS
        );
        assert_eq!(get_tikv_isolation_level(IsoLevel(9)), tikv::IsoLevel::SI);
        assert_eq!(
            get_tikv_priority(tidb_kv::kv::PriorityHigh),
            tikv::Priority::High
        );
        assert_eq!(
            get_tikv_priority(tidb_kv::kv::PriorityLow),
            tikv::Priority::Low
        );
        assert_eq!(get_tikv_priority(7), tikv::Priority::Normal);
    }
}
